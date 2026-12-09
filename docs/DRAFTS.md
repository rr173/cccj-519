# 具名质检草稿（可重开的更正工作区）

夜班发现样品记录需要更正时，可以先在一份**独立、具名、可重开**的草稿里
试扫与修改，确认后再整体发布到线上库。草稿从**创建时的已提交库状态**
开始，工作人员可以反复提交已有样品的正文与条码更改；按样品号和扫码
都只看到本草稿的结果。程序重启后仍可按名打开同一份草稿继续编辑或
申请发布。

## Python 调用说明

### 打开线上库并创建草稿

```python
from bplustree import BPlusTree, DraftConflictError, BatchError

tree = BPlusTree('/data/samples.db', order=50, value_size=32)

# 唯一名称；重复创建会抛 DraftError。名称限 1..64 位
# ASCII 字母/数字/ . _ -，且以字母或数字开头。
draft = tree.create_draft('night-shift-20261209')

tree.list_draft_names()          # ['night-shift-20261209']
tree.draft_exists('night-shift-20261209')   # True
```

草稿创建时会把当时所有已提交内容合并到一个一致点，并固定三份根页
（正文树、条码→样品、样品→条码）。此后线上的普通读写、WAL 合并、
其他草稿都不会改变这份草稿看到的样品。

### 在草稿里反复提交批次

操作 dict 与线上 `submit_batch()` 完全相同，校验规则也一致：只接受
创建时已存在的样品号、一批内样品号不重复、条码合法、按整批最终归属
判冲突，因此**一次交换两个样品的条码**合法：

```python
draft.submit_batch([
    {'sample': 17, 'barcode': 'A014', 'content': b'更正后的17号正文'},
    {'sample': 29, 'barcode': 'B220'},   # 只改条码，正文保留
])

# 同一批内互换两个样品的条码（17 拿 B220，29 拿 A014）
draft.submit_batch([
    {'sample': 17, 'barcode': 'B220'},
    {'sample': 29, 'barcode': 'A014'},
])

# 之后还可以继续改：解绑、换绑、再覆盖正文……
draft.submit_batch([{'sample': 17, 'barcode': None}])
```

整批在草稿自己的 delta WAL 中一次提交：非法批次（未知样品、重复样品、
非法条码、批内冲突、与草稿当前归属冲突等）抛 `BatchError`，草稿保持
原状；部分写入的残缺提交在恢复后不可见。

### 草稿里的按号与扫码读取

```python
draft.get(17)                 # 草稿最终正文；未改过的样品返回创建时正文
draft.barcode_of(17)          # 草稿当前条码；解绑后为 None
draft.scan('A014')            # -> (样品号, 该样品在草稿中的确切正文)
draft.scan('NOT-REGISTERED')  # None

list(draft.keys())                       # 与创建时相同的样品号集合
dict(draft.items(slice(0, 100)))         # 按号遍历，值叠加草稿更正
```

扫码返回的正文始终是**草稿视角**的正文：即使某个条码的绑定没有被草稿
改动、仍指向创建时的样品，只要该样品的正文在草稿里被替换，`scan()`
就返回草稿正文。草稿中的解绑以墓碑覆盖基线条码，所以基线里存在、
草稿里释放的条码扫码返回 `None`。

线上库在草稿编辑期间照常服务：

```python
tree.get(17)            # 仍是线上正文，草稿改动不可见
tree.scan('A014')       # 仍是线上归属
tree.submit_batch([...])  # 普通线上写批与草稿互不阻塞
```

### 程序重开后按名继续

草稿保存在库旁的 `<库文件>.drafts/` 目录（清单 JSON + 每草稿一份私有
delta 库），基线段以持久文件保留。新进程直接按名打开：

```python
tree = BPlusTree('/data/samples.db', order=50, value_size=32)
draft = tree.open_draft('night-shift-20261209')
draft.get(17)                    # 上次确认的草稿编辑仍在
draft.submit_batch([...])        # 未发布的草稿可以继续修改
```

### 申请发布

```python
result = draft.publish()
print(result.name)          # 'night-shift-20261209'
print(result.publish_seq)  # 本次发布的全局事务序号（可作幂等凭据）
print(result.samples)       # 真正与创建时不同、被合并的样品号（升序元组）
```

发布只影响**草稿最终状态与创建时不同**的样品（正文或条码任一不同）；
没有任何差异的草稿发布返回空 `samples=()` 并转为已发布。

发布在**一个线上 WAL 提交**内完成校验与合并，成功时整份更正一次生效，
期间其他线上改动全部保留。发布后草稿停止编辑：

```python
draft.is_published          # True
draft.submit_batch([...])   # 抛 DraftError（只读）
draft.publish() == result  # 再次发布返回同一个原成功结果
```

即使进程在发布提交后、应答前崩溃，重开后 `open_draft(name).publish()`
也会返回相同结果（发布结果记录在线上库内部的发布树中，与合并在同一
WAL COMMIT 生效；清单文件只是缓存）。发布之后线上继续发生的更新不受
重复发布影响。

### 发布的两类拒绝（失败时线上库与草稿都保持原状）

1. **基线过期**：待发布样品中，只要有样品在草稿创建后被线上成功改过
   正文或条码——**即使后来又改回原值**——整次发布抛
   `DraftConflictError`（它同时是 `BatchError` / `DraftError` 的子类）。
   每个样品的最后修改序号保存在库内版本树与元数据页的全局序号中，与
   改动同一事务提交，重启后仍然有效。
2. **条码争用**：按当前线上归属做整批最终归属检查；若合入后某个条码
   会与**不参与本次发布**的线上样品冲突，抛 `DraftConflictError`。
   发布批次内部的互换/转手仍然合法。

失败后草稿仍是 `editing`，工作人员可以调整更正（例如换掉争用条码）
再试：

```python
try:
    draft.publish()
except DraftConflictError as exc:
    print('发布被拒绝:', exc)
    draft.submit_batch([{'sample': 0, 'barcode': 'ANOTHER-CODE'}])
    draft.publish()
```

### 发布前后的读事务

发布前后可以各开一个普通线上快照，二者保留各自视图，期间允许正常
写入与 WAL 合并：

```python
before = tree.snapshot()
result = draft.publish()
after = tree.snapshot()

tree.submit_batch([...])
tree.checkpoint()          # 两个快照打开期间合并照常完成

before.get(17)             # 发布前时点
after.get(17)              # 发布后时点
before.close(); after.close()
```

## 持久性与崩溃恢复

* 草稿的每批编辑在其私有 delta 库的**一条 WAL COMMIT** 中落盘；
  delta WAL 末帧部分字节、页数据截断时，重开只忽略残缺记录，已确认
  的草稿编辑完整恢复，未提交变化不可见。
* 草稿创建时先做一次合并形成一致点；之后线上每次 WAL 合并若有草稿
  钉住基线，都会先把被覆盖页的前像写入持久段文件
  （`<库>-wal.seg-N`，重启后重建索引），草稿基线路径按“最旧命中段”
  读取创建时版本。段文件在所有相关草稿存在期间不会被回收。
* 线上合并中途留下只写了一部分的数据页、或 WAL 末帧残缺时，沿用既有
  重放机制修复：已确认的线上更新与发布结果一起恢复；完整提交但未应答
  的操作允许整体生效。
* 重开后：未发布草稿可继续编辑；已成功发布的草稿可查询/重复发布并
  得到原结果。

## 磁盘预算（大正文库）

草稿不复制整库：每份草稿只保存自己替换的正文/条码增量（私有 delta
库）以及线上合并时被覆盖页的前像段。任务书场景的实测见下：两份草稿
各替换 16 份 16 KiB 正文、线上另改 16 份互不重合样品、带着两份草稿
完成合并、重开后发布其一，库目录全部文件（含历史段与临时文件）的
实际分配峰值相对创建草稿前仅增加约 **4.5 MiB**，远低于 **32 MiB**
预算。

## 可复跑的验证

验证依赖与库本身一致（`cachetools`、`rwlock`，测试还需 `pytest`）；
在仓库根目录安装即可：`pip install -e .[tests]`
（无 pip 的精简环境可自行安装这三个包；崩溃子进程会把 user
site-packages 追加到 `sys.path`，与 `scripts/verify_stress.py` 的做法
相同）。

### 草稿功能与崩溃恢复

```bash
python3 -m pytest tests/test_drafts.py tests/test_drafts_crash.py -q
```

* `tests/test_drafts.py`（27 例）：命名/唯一性/非法名、创建时点隔离、
  双草稿隔离、草稿批次全部规则与互换、多层条码叠加（换绑/解绑/转手）、
  失败原子性、同进程重开续编、大溢出正文、遍历叠加、发布只合并差异、
  空草稿、幂等与重启幂等、改回原值仍拒绝、非参与样品条码争用、失败
  原子性、发布前后快照与合并、多轮合并后基线、并发草稿与同草稿串行。
* `tests/test_drafts_crash.py`（8 例，子进程 `os._exit` 模拟异常退出）：
  草稿编辑随 kill 存活、delta WAL 残帧丢弃、delta 数据页撕裂由 WAL
  重放修复、发布结果 kill 后可查询且幂等、线上 WAL 残尾不影响未发布
  草稿、钉住段跨重启隔离并支持发布、重启后过期仍拒绝、线上页撕裂与
  草稿并存时三类结果全部恢复。

### 8192 份大正文库与 32 MiB 预算

```bash
python3 scripts/verify_drafts.py all
```

可选 `--dir DIR` 指定库目录（默认新建临时目录）。脚本分
`setup / draft / publish / verify` 四个子进程阶段（与
`scripts/verify_stress.py` 同样的阶段划分），父进程以 20 ms 间隔递归
采样库目录的实际分配块，断言峰值增量 ≤ 32 MiB，并逐字节核对全部
8192 份正文与条码归属。也可以只跑某一阶段：

```bash
python3 scripts/verify_drafts.py setup   --dir /tmp/draft-demo
python3 scripts/verify_drafts.py draft   --dir /tmp/draft-demo
python3 scripts/verify_drafts.py publish --dir /tmp/draft-demo
python3 scripts/verify_drafts.py verify  --dir /tmp/draft-demo
```

一次完整运行（开发机，约 15 秒）的关键输出：

```
setup: 8192 samples x 16 KiB with barcodes merged at ...
draft phase OK: two drafts edited, online group changed, merge with pins consistent
publish phase OK: alpha published 16 samples (seq 18), beta frozen with its corrections, snapshots consistent
verify: all 8192 samples and barcodes match; beta draft intact; alpha publish result stable
disk base=165.32 MiB  peak=169.85 MiB  increment=4.53 MiB (budget 32 MiB)
DRAFT BUDGET OK: all files of the library peaked within +32 MiB
ALL DRAFT CHECKS PASSED
```

把该场景纳入 pytest：

```bash
python3 -m pytest tests/test_draft_stress_script.py -q
```

### 全量回归

```bash
python3 -m pytest tests/ -q
python3 -m pycodestyle --ignore=E252,E226,W504 bplustree tests
```

## 实现要点（存储格式）

* 草稿清单：`<库名>.drafts/<name>.json`，原子 temp+rename+fsync；
  记录名称、三份创建根页、段起始 floor、创建时全局序号、delta 文件名
  与库参数、发布状态/序号/样品清单（缓存）。
* 草稿增量：`<库名>.drafts/delta-<name>.db` 是一个完整的小 `BPlusTree`
  （整数键正文树 + 自有 b2s/s2b 两棵登记树，值用墓碑 `b''` 表示释放），
  复用全部 WAL、崩溃恢复、溢出页与事务机制。
* 基线钉住：`FileMemory._pins` 让每次有草稿的检查点都写前像段；段文件
  在进程重启后由 `SegmentReader` 重建 PREIMAGE 索引并重新登记，GC 按
  各钉的 floor 保留。
* 线上元数据页（第 0 页）扩展：版本树根页（偏移 32）、全局改动序号
  u64（偏移 36）、发布结果树根页（偏移 44）；旧库这些字节为 0，直接
  兼容。版本树 `ver`：样品号 → 最后一次实际修改事务序号；发布树 `pub`：
  草稿名 → 发布事务序号，与发布合并在同一 COMMIT 记录中生效。
