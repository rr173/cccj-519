# BPlusTree 异地备份与恢复

本文档说明整数键 BPlusTree 的 Python 备份与灾难恢复功能：在源库继续
对外服务时，从一个仍打开的读事务（`snapshot`）生成完整备份，之后再从
更晚的读事务生成以该完整备份为基准的增量；异地仅凭完整备份即可建成
备用库，收到配套增量后把备用库更新到对应时点。恢复出的库就是一个普通
BPlusTree 文件，用原有方式打开、读写、扫码即可。

## 恢复范围

备份只交付**线上库**的三部分内容：

* 主树：全部线上样品号与正文的精确字节（含超过 `value_size` 后存入
  溢出页的大正文）；
* `b2s` 条码树：条码到样品号的当前归属；
* `s2b` 样品树：样品号到条码的当前归属，解绑以空墓碑值记录。

因此新增样品、正文替换、条码互换、条码解绑都能正确恢复。草稿、订阅及
其确认进度位于独立的树与 `<数据库>.drafts/` 目录中，**不随备份交付**；
在恢复出的库上可以重新创建草稿和订阅。

## Python 调用说明

```python
from bplustree import (
    BPlusTree, create_full_backup, create_incremental_backup,
    restore_full_backup, apply_incremental_backup,
    BackupError, BackupMismatchError,
)

tree = BPlusTree('/data/samples.db', order=50, value_size=32)

# 1) 在读事务上生成完整备份
with tree.snapshot() as snap:
    create_full_backup(snap, '/transfer/full')

# 源库可以继续确认写批、完成 WAL 合并……

# 2) 在更晚的读事务上，以同一份完整备份为基准生成增量
with tree.snapshot() as later_snap:
    create_incremental_backup(
        later_snap, '/transfer/full', '/transfer/inc')
```

异地（完全无法访问源库和任何源端文件）：

```python
# 3) 仅凭完整备份建成基准库
restore_full_backup('/transfer/full', '/standby/samples.db')

standby = BPlusTree('/standby/samples.db',
                    order=50, value_size=32)
standby.scan('A014')          # 与完整备份所依据的读事务一致
standby.close()

# 4) 收到配套增量后更新备用库（恢复程序独占该库）
apply_incremental_backup('/transfer/inc', '/standby/samples.db')
```

### 备份目录布局

每个备份是一个只含两个文件的自包含目录，不依赖源库的任何其他文件
（WAL、段文件、草稿目录等都不需要拷贝）：

| 文件           | 内容                                                       |
|----------------|------------------------------------------------------------|
| `manifest.json`| 格式、备份身份、基准身份、树参数、三个根页号、逻辑指纹     |
| `pages.data`   | 长度前缀的页镜像帧：`页号(4) + 页长(4) + 整页字节`          |

完整备份写入从读事务三个根页可达的每一页；增量只写入与基准字节不同的
页镜像，因此传输量与实际改动成正比。

## 读事务一致性

`create_full_backup` 与 `create_incremental_backup` 都接收一个仍打开的
`Snapshot`。备份遍历的每一页都经快照自己的页面解析读取（WAL 已提交帧、
为快照保留的合并前映像、以及树文件中未被覆盖的页），所以：

* 备份严格反映该读事务打开时的状态；
* 读事务打开后才提交的写入不会进入对应备份，即使源库在备份期间持续
  确认写批并完成 WAL 合并；
* 两个分别锚定换签前后的读事务可以同时持有，各自产出互相独立的备份。

## 基准匹配与明确拒绝

每个备份在清单里带一个 16 字节随机身份；恢复库把当前状态的身份持久化
在元数据页尾部的标记里，普通写入和 WAL 合并都会保留该标记。

增量清单同时记录自身身份与其基准身份。应用时：

* 备用库当前身份等于增量基准身份 → 重放；
* 备用库当前身份等于增量自身身份 → 该增量已生效，直接成功返回（幂等）；
* 两者都不匹配（增量基于另一份不同状态的完整备份，或树参数不同）→
  抛出 `BackupMismatchError`，**在写入任何页之前拒绝**，备用库原有内容
  仍可正常打开和读取。

增量也可以以前一个增量为基准形成链条；清单中的 `root_backup_id` 始终
指向链条最初的完整备份。

## 崩溃恢复语义

一次增量应用在单个 WAL 写事务内重放全部页镜像、切换三个根页并更新
身份标记，提交后立即合并进库文件。因此在恢复程序独占备用库期间：

* **日志尾部只写了一部分**：没有 COMMIT 帧的尾部帧在下次打开时被
  恢复逻辑丢弃，备用库保持完整的基准状态；
* **数据页只落下了一部分（合并途中崩溃）**：已提交的 WAL 在下次打开
  时整体重放，备用库到达完整的目标状态；
* 正文与条码归属随同一事务提交或一起回滚，不会出现跨时点的混合结果；
* 已返回成功的增量在重开后必然生效；
* 未应答时可以再次提交同一份增量：未提交则重放到目标状态，已提交则
  按幂等规则直接成功。

## 可复跑验证

```
pytest tests/test_backup.py tests/test_backup_crash.py
python3 scripts/verify_backup.py all --dir DIR
```

验证脚本的 `all` 依次执行 `setup / transfer / restore / crash /
mismatch`：建立 2048 份各 32 KiB 难压缩正文且每份带条码的基准库，替换
8 份正文、互换其中两份的条码、解绑一份并新增 1 份同规格样品，断言增量
目录内全部新增文件按字节长度合计不超过 8 MiB（实测约 0.35 MiB），并在
子进程模拟两类崩溃后核对完整基准/完整目标状态及重复提交的最终结果。
