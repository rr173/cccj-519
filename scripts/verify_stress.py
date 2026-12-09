#!/usr/bin/env python3
"""可复跑验证：在役大正文库上的条码登记资源预算与快照一致性。

场景（对应任务书）：
  1. setup  —— 生成 4096 份 32 KiB 难压缩正文并登记各自条码，正常合并后关闭；
  2. serve  —— 从合并后的磁盘状态打开库（被计量的服务进程）：
               打开读事务 T1；完成一次条码互换并替换两份正文；打开读事务 T2；
               在两份事务均保留期间覆盖 16 份正文并完成一次 WAL 合并；
               合并后两份视图仍按原来的条码读回各自时点的完整字节。
               校验：峰值常驻内存增量 ≤ 64 MiB，库管理文件的实际分配空间
               峰值增量 ≤ 64 MiB；
  3. verify —— 独立进程重新打开库，逐字节校验全部 4096 份正文与条码归属
               （其内存按任务书另计）。

用法：
  python3 scripts/verify_stress.py all [--dir DIR]
  python3 scripts/verify_stress.py setup|serve|verify [--dir DIR]
"""
import argparse
import glob
import os
import random
import resource
import subprocess
import sys
import tempfile

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)
# 允许以 python3 -I 运行：显式找回依赖所在的 user site-packages
import site
sys.path.append(site.getusersitepackages())

SAMPLES = 4096
CONTENT_SIZE = 32 * 1024
RSS_BUDGET = 64 * 1024 * 1024
DISK_BUDGET = 64 * 1024 * 1024

CONTENT_SEED = 0xC0FFEE0000
SWAP_SEED = 0xBEEF000000
OVERWRITE_SEED = 0x0DD0000000

# 参与条码互换的两份样品与参与覆盖的十六份样品
SWAP_A, SWAP_B = 17, 29
OVERWRITTEN = list(range(1000, 1016))


def barcode(i):
    return 'BC{:06d}'.format(i)


def content(i):
    """第 i 份样品的初始正文（确定性、难压缩）。"""
    return random.Random(CONTENT_SEED + i).randbytes(CONTENT_SIZE)


def swapped_content(i):
    """互换批次中样品 i 的新正文。"""
    return random.Random(SWAP_SEED + i).randbytes(CONTENT_SIZE)


def overwritten_content(i):
    """覆盖批次中样品 i 的新正文。"""
    return random.Random(OVERWRITE_SEED + i).randbytes(CONTENT_SIZE)


def expected_content(i):
    """全部批次完成后样品 i 应有的正文。"""
    if i in (SWAP_A, SWAP_B):
        return swapped_content(i)
    if i in OVERWRITTEN:
        return overwritten_content(i)
    return content(i)


def db_path(directory):
    return os.path.join(directory, 'samples.db')


def peak_rss_bytes():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def managed_disk_bytes(path):
    """库所管理的全部文件（含 WAL 与段文件）的实际分配空间。"""
    total = 0
    for candidate in glob.glob(path + '*'):
        total += os.stat(candidate).st_blocks * 512
    return total


def cmd_setup(args):
    from bplustree import BPlusTree

    path = db_path(args.dir)
    for stale in glob.glob(path + '*'):
        os.unlink(stale)

    tree = BPlusTree(path, order=50, value_size=32, cache_size=64)
    tree.batch_insert((i, content(i)) for i in range(SAMPLES))
    # 分批登记全部条码
    batch_size = 512
    for start in range(0, SAMPLES, batch_size):
        tree.submit_batch([
            {'sample': i, 'barcode': barcode(i)}
            for i in range(start, min(start + batch_size, SAMPLES))
        ])
    tree.checkpoint()   # 一次正常合并
    tree.close()
    print('setup: {} samples of {} KiB registered, database at {}'.format(
        SAMPLES, CONTENT_SIZE // 1024, path))


def cmd_serve(args):
    from bplustree import BPlusTree

    path = db_path(args.dir)
    rss_base = peak_rss_bytes()
    disk_base = managed_disk_bytes(path)
    disk_peak = disk_base

    def track_disk():
        nonlocal disk_peak
        disk_peak = max(disk_peak, managed_disk_bytes(path))

    tree = BPlusTree(path, order=50, value_size=32, cache_size=64)
    track_disk()

    # 读事务 T1 在互换前打开
    t1 = tree.snapshot()

    # 两份样品互换条码并替换正文
    tree.submit_batch([
        {'sample': SWAP_A, 'barcode': barcode(SWAP_B),
         'content': swapped_content(SWAP_A)},
        {'sample': SWAP_B, 'barcode': barcode(SWAP_A),
         'content': swapped_content(SWAP_B)},
    ])
    track_disk()

    # 读事务 T2 在互换后打开
    t2 = tree.snapshot()

    # 两份事务均保留期间：覆盖 16 份正文并完成一次 WAL 合并
    tree.submit_batch([
        {'sample': i, 'content': overwritten_content(i)} for i in OVERWRITTEN
    ])
    track_disk()
    tree.checkpoint()
    track_disk()

    # 合并之后，两份视图仍按原来的条码读回各自时点的完整字节
    assert t1.scan(barcode(SWAP_A)) == (SWAP_A, content(SWAP_A))
    assert t1.scan(barcode(SWAP_B)) == (SWAP_B, content(SWAP_B))
    assert t2.scan(barcode(SWAP_A)) == (SWAP_B, swapped_content(SWAP_B))
    assert t2.scan(barcode(SWAP_B)) == (SWAP_A, swapped_content(SWAP_A))
    for i in OVERWRITTEN:
        assert t1.get(i) == content(i)
        assert t2.get(i) == content(i)
        assert t1.scan(barcode(i)) == (i, content(i))
        assert t2.scan(barcode(i)) == (i, content(i))
    # 当前视图当然看到最新状态
    assert tree.scan(barcode(SWAP_A)) == (SWAP_B, swapped_content(SWAP_B))
    for i in OVERWRITTEN:
        assert tree.get(i) == overwritten_content(i)

    t1.close()
    t2.close()
    track_disk()
    tree.close()
    track_disk()

    rss_delta = peak_rss_bytes() - rss_base
    disk_delta = disk_peak - disk_base
    print('serve: peak RSS +{:.1f} MiB, peak managed disk +{:.1f} MiB '
          '(budgets: 64 MiB each)'.format(rss_delta / 2**20,
                                          disk_delta / 2**20))
    assert rss_delta <= RSS_BUDGET, \
        'RSS budget exceeded: {} bytes'.format(rss_delta)
    assert disk_delta <= DISK_BUDGET, \
        'disk budget exceeded: {} bytes'.format(disk_delta)
    print('serve: snapshot views consistent after merge, budgets OK')


def cmd_verify(args):
    from bplustree import BPlusTree

    tree = BPlusTree(db_path(args.dir), order=50, value_size=32, cache_size=64)
    for i in range(SAMPLES):
        assert tree.get(i) == expected_content(i), 'sample {} content'.format(i)
    for i in range(SAMPLES):
        expected_sample = i
        if i == SWAP_A:
            expected_sample = SWAP_B
        elif i == SWAP_B:
            expected_sample = SWAP_A
        rv = tree.scan(barcode(i))
        assert rv == (expected_sample, expected_content(expected_sample)), \
            'barcode {}'.format(barcode(i))
        assert tree.barcode_of(expected_sample) == barcode(i)
    assert list(tree.keys()) == list(range(SAMPLES))
    tree.close()
    print('verify: all {} samples and barcodes match'.format(SAMPLES))


def cmd_all(args):
    script = os.path.abspath(__file__)
    for phase in ('setup', 'serve', 'verify'):
        cmd = [sys.executable, '-I', script, phase, '--dir', args.dir]
        env = dict(os.environ, PYTHONPATH=REPO_ROOT)
        subprocess.run(cmd, check=True, env=env)
    print('ALL CHECKS PASSED')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase', choices=('setup', 'serve', 'verify', 'all'))
    parser.add_argument('--dir', default=None,
                        help='directory holding the database '
                             '(default: a fresh temporary directory)')
    args = parser.parse_args()
    if args.dir is None:
        args.dir = tempfile.mkdtemp(prefix='bplustree-stress-')
        print('using temporary directory {}'.format(args.dir))
    os.makedirs(args.dir, exist_ok=True)

    if args.phase == 'all':
        cmd_all(args)
    else:
        globals()['cmd_' + args.phase](args)


if __name__ == '__main__':
    main()
