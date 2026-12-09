#!/usr/bin/env python3
"""可复跑验证：具名质检草稿的隔离、重开、发布与 32 MiB 磁盘预算。

对应任务书的在役大正文库场景：

  setup   —— 从空库建立 8192 份样品，每份登记唯一条码并写入 16 KiB
             独立、难压缩正文；正常合并（checkpoint）后关闭，得到
             “已正常合并的库”。
  draft   —— 新进程打开库（被计量窗口起点之前的基准由 all 记录）：
             创建两份具名草稿 qa-alpha / qa-beta，分别替换互不重合的
             16 份正文（A=0..15、B=16..31）；线上另改 C=32..47 共 16 份；
             三组样品互不重合。带着两份草稿完成一次 WAL 合并（持久化
             基线段），断言草稿/线上各自视图后干净关闭。
  publish —— 又一个新进程“程序重开”：按名打开两份草稿，确认编辑仍在；
             在发布前后各开一个线上读事务；发布 qa-alpha（只影响 A 组
             与创建时不同的 16 份），重复发布返回同一结果；随后在两个
             读事务均保留时再写 D=48..51 四份并完成合并，断言两个视图
             各自保持打开时点；qa-beta 仍能看到创建时的线上数据（A 组
             仍是旧正文、C 组也是创建时正文）与自己的 B 组更正。
  verify  —— 独立进程逐字节核对线上全部 8192 份正文与条码归属，并复查
             qa-beta 草稿视图。

预算断言（all 阶段的父进程后台采样 + 各阶段自报峰值）：
  从创建草稿前的磁盘已分配总量到发布成功（含重开、历史段与临时文件），
  库目录内全部文件（递归，含目录块、WAL、seg 段、草稿 delta 库）的
  实际分配空间峰值增量 <= 32 MiB。

用法：
  python3 scripts/verify_drafts.py all [--dir DIR]
  python3 scripts/verify_drafts.py setup|draft|publish|verify [--dir DIR]
"""
import argparse
import glob
import os
import random
import resource
import subprocess
import sys
import tempfile
import threading
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)
# 允许以 python3 -I 运行：显式找回依赖所在的 user site-packages
import site
sys.path.append(site.getusersitepackages())

SAMPLES = 8192
CONTENT_SIZE = 16 * 1024
DISK_BUDGET = 32 * 1024 * 1024

CONTENT_SEED = 0xC0FFEE0D_00000000
DRAFT_A_SEED = 0xA1A10000_00000000
DRAFT_B_SEED = 0xB2B20000_00000000
ONLINE_SEED = 0x0D110110_00000000
EXTRA_SEED = 0xE3E3A000_00000000

A_GROUP = list(range(0, 16))
B_GROUP = list(range(16, 32))
C_GROUP = list(range(32, 48))
D_GROUP = list(range(48, 52))

DRAFT_A = 'qa-alpha'
DRAFT_B = 'qa-beta'


def barcode(i):
    return 'QC{:06d}'.format(i)


def content(i):
    """第 i 份样品的初始正文（确定性、难压缩，16 KiB）。"""
    return random.Random(CONTENT_SEED + i).randbytes(CONTENT_SIZE)


def draft_a_content(i):
    return random.Random(DRAFT_A_SEED + i).randbytes(CONTENT_SIZE)


def draft_b_content(i):
    return random.Random(DRAFT_B_SEED + i).randbytes(CONTENT_SIZE)


def online_content(i):
    return random.Random(ONLINE_SEED + i).randbytes(CONTENT_SIZE)


def extra_content(i):
    return random.Random(EXTRA_SEED + i).randbytes(CONTENT_SIZE)


def expected_online_content(i):
    if i in A_GROUP:
        return draft_a_content(i)
    if i in C_GROUP:
        return online_content(i)
    if i in D_GROUP:
        return extra_content(i)
    # B_GROUP 所在草稿未发布，其余样品保持创建时正文
    return content(i)


def db_path(directory):
    return os.path.join(directory, 'samples.db')


def managed_disk_bytes(directory):
    """库目录内全部文件与目录的实际分配空间（st_blocks * 512）。"""
    total = 0
    for root, dirs, files in os.walk(directory):
        try:
            total += os.stat(root).st_blocks * 512
        except FileNotFoundError:
            pass
        for name in files:
            p = os.path.join(root, name)
            try:
                total += os.stat(p).st_blocks * 512
            except FileNotFoundError:
                pass
    return total


def peak_rss_mib():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


class DiskTracker:
    def __init__(self, directory):
        self.directory = directory
        self.base = managed_disk_bytes(directory)
        self.peak = self.base

    def track(self, label=''):
        now = managed_disk_bytes(self.directory)
        if now > self.peak:
            self.peak = now
        return now

    def report(self):
        delta = self.peak - self.base
        print('DISK_PEAK delta={:.2f} MiB (peak {:.2f} MiB, base {:.2f} MiB)'
              ' rss_max={:.1f} MiB'.format(
                  delta / 2**20, self.peak / 2**20, self.base / 2**20,
                  peak_rss_mib()))
        return delta


def clean_directory(directory):
    for name in os.listdir(directory):
        p = os.path.join(directory, name)
        if os.path.isdir(p) and not os.path.islink(p):
            for root, dirs, files in os.walk(p, topdown=False):
                for f in files:
                    try:
                        os.unlink(os.path.join(root, f))
                    except FileNotFoundError:
                        pass
                for d in dirs:
                    try:
                        os.rmdir(os.path.join(root, d))
                    except OSError:
                        pass
            try:
                os.rmdir(p)
            except OSError:
                pass
        else:
            try:
                os.unlink(p)
            except FileNotFoundError:
                pass


# #####################################################################
# setup
# #####################################################################

def cmd_setup(args):
    from bplustree import BPlusTree

    directory = args.dir
    os.makedirs(directory, exist_ok=True)
    clean_directory(directory)
    path = db_path(directory)

    tree = BPlusTree(path, order=50, value_size=32, cache_size=64)
    tree.batch_insert((i, content(i)) for i in range(SAMPLES))
    batch_size = 512
    for start in range(0, SAMPLES, batch_size):
        tree.submit_batch([
            {'sample': i, 'barcode': barcode(i)}
            for i in range(start, min(start + batch_size, SAMPLES))
        ])
    tree.checkpoint()   # 一次正常合并
    tree.close()
    print('setup: {} samples x {} KiB with barcodes merged at {}'.format(
        SAMPLES, CONTENT_SIZE // 1024, path))


# #####################################################################
# draft phase: create two drafts, edit disjoint groups, online group, merge
# #####################################################################

def cmd_draft(args):
    from bplustree import BPlusTree

    directory = args.dir
    path = db_path(directory)
    tracker = DiskTracker(directory)
    tracker.track('open')

    tree = BPlusTree(path, order=50, value_size=32, cache_size=64)
    tracker.track('opened')

    da = tree.create_draft(DRAFT_A)
    db = tree.create_draft(DRAFT_B)
    tracker.track('drafts-created')

    da.submit_batch([
        {'sample': i, 'content': draft_a_content(i)} for i in A_GROUP
    ])
    db.submit_batch([
        {'sample': i, 'content': draft_b_content(i)} for i in B_GROUP
    ])
    tracker.track('draft-edits')

    tree.submit_batch([
        {'sample': i, 'content': online_content(i)} for i in C_GROUP
    ])
    tracker.track('online-edits')

    # --- Draft A sees its own corrections and the frozen creation state ---
    for i in A_GROUP:
        assert da.get(i) == draft_a_content(i), 'A content {}'.format(i)
        assert da.scan(barcode(i)) == (i, draft_a_content(i)), \
            'A scan {}'.format(i)
    for i in B_GROUP:
        assert da.get(i) == content(i)
        assert da.scan(barcode(i)) == (i, content(i))
    for i in C_GROUP:
        assert da.get(i) == content(i), 'A must not see online C change'
        assert da.scan(barcode(i)) == (i, content(i))
    for i in list(range(52, SAMPLES))[::97]:
        assert da.get(i) == content(i)
        assert da.scan(barcode(i)) == (i, content(i))

    # --- Draft B symmetric ---
    for i in B_GROUP:
        assert db.get(i) == draft_b_content(i)
        assert db.scan(barcode(i)) == (i, draft_b_content(i))
    for i in A_GROUP:
        assert db.get(i) == content(i)
        assert db.scan(barcode(i)) == (i, content(i))
    for i in C_GROUP:
        assert db.get(i) == content(i), 'B must not see online C change'
        assert db.scan(barcode(i)) == (i, content(i))

    # --- Online sees only the online group, never the drafts ---
    for i in C_GROUP:
        assert tree.get(i) == online_content(i)
        assert tree.scan(barcode(i)) == (i, online_content(i))
    for i in A_GROUP + B_GROUP:
        assert tree.get(i) == content(i), 'draft edit leaked online'
        assert tree.scan(barcode(i)) == (i, content(i))
    tracker.track('assertions')

    # 带着两份草稿完成合并：持久化基线段
    tree.checkpoint()
    tracker.track('checkpoint')

    # Merge must not change any draft view
    for i in A_GROUP:
        assert da.scan(barcode(i)) == (i, draft_a_content(i))
    for i in B_GROUP:
        assert db.scan(barcode(i)) == (i, draft_b_content(i))
    for i in C_GROUP:
        assert da.scan(barcode(i)) == (i, content(i))
        assert db.scan(barcode(i)) == (i, content(i))
    assert tree.scan(barcode(C_GROUP[0])) == (
        C_GROUP[0], online_content(C_GROUP[0]))

    tree.close()
    tracker.track('closed')
    delta = tracker.report()
    print('draft phase OK: two drafts edited, online group changed, '
          'merge with pins consistent')
    print('DRAFT_PHASE_DISK_DELTA_BYTES {}'.format(int(delta)))


# #####################################################################
# publish phase: restart, publish A, snapshots around publish, keep B frozen
# #####################################################################

def cmd_publish(args):
    from bplustree import BPlusTree

    directory = args.dir
    path = db_path(directory)
    tracker = DiskTracker(directory)

    # “程序重开”：新进程重新打开库并按名打开草稿
    tree = BPlusTree(path, order=50, value_size=32, cache_size=64)
    da = tree.open_draft(DRAFT_A)
    db = tree.open_draft(DRAFT_B)
    tracker.track('reopened')

    for i in A_GROUP:
        assert da.get(i) == draft_a_content(i), 'A edit lost across restart'
    for i in B_GROUP:
        assert db.get(i) == draft_b_content(i), 'B edit lost across restart'

    # 发布前的线上读事务
    before = tree.snapshot()

    result_a = da.publish()
    assert tuple(result_a.samples) == tuple(A_GROUP), result_a
    tracker.track('published-a')

    for i in A_GROUP:
        assert tree.get(i) == draft_a_content(i)
        assert tree.scan(barcode(i)) == (i, draft_a_content(i))
    # 未参与发布的三组保持各自状态
    for i in B_GROUP:
        assert tree.get(i) == content(i)
    for i in C_GROUP:
        assert tree.get(i) == online_content(i)

    # 发布后的线上读事务
    after = tree.snapshot()

    # 同名草稿重复发布返回原结果，线上后续更新仍保留
    assert da.publish() == result_a

    # 两个读事务保留期间的正常写入与 WAL 合并
    tree.submit_batch([
        {'sample': i, 'content': extra_content(i)} for i in D_GROUP
    ])
    tree.checkpoint()
    tracker.track('extra-write-checkpoint')

    # snap_before 打开于 A 发布之前：A 组仍是创建正文，C 组已是 draft
    # 阶段线上改动后的状态，D 组是初始正文
    for i in A_GROUP:
        assert before.get(i) == content(i), 'before-snap A {}'.format(i)
        assert before.scan(barcode(i)) == (i, content(i))
    for i in C_GROUP:
        assert before.get(i) == online_content(i)
    for i in D_GROUP:
        assert before.get(i) == content(i)
        assert before.scan(barcode(i)) == (i, content(i))

    # snap_after 打开于 A 发布之后、D 写入之前
    for i in A_GROUP:
        assert after.get(i) == draft_a_content(i)
        assert after.scan(barcode(i)) == (i, draft_a_content(i))
    for i in C_GROUP:
        assert after.get(i) == online_content(i)
    for i in D_GROUP:
        assert after.get(i) == content(i), 'after-snap must predate D write'

    # 当前线上：A 已发布，C/D 是线上改动，B 仍为初始
    for i in A_GROUP:
        assert tree.get(i) == draft_a_content(i)
    for i in B_GROUP:
        assert tree.get(i) == content(i)
    for i in C_GROUP:
        assert tree.get(i) == online_content(i)
    for i in D_GROUP:
        assert tree.get(i) == extra_content(i)

    # 关键：另一份草稿 beta 在 A 发布 + 后续合并之后，仍看到建立时的
    # 线上数据（A/C 组均为 S0 正文）以及自己的 B 组更正
    for i in B_GROUP:
        assert db.get(i) == draft_b_content(i), 'B own correction'
        assert db.scan(barcode(i)) == (i, draft_b_content(i))
    for i in A_GROUP:
        assert db.get(i) == content(i), 'B baseline A changed by publish'
        assert db.scan(barcode(i)) == (i, content(i))
    for i in C_GROUP:
        assert db.get(i) == content(i), 'B baseline C changed online'
        assert db.scan(barcode(i)) == (i, content(i))
    for i in D_GROUP:
        assert db.get(i) == content(i)

    before.close()
    after.close()
    tree.close()
    tracker.track('closed')
    delta = tracker.report()
    print('publish phase OK: alpha published {} samples (seq {}), '
          'beta frozen with its corrections, snapshots consistent'.format(
              len(result_a.samples), result_a.publish_seq))
    print('PUBLISH_PHASE_DISK_DELTA_BYTES {}'.format(int(delta)))


# #####################################################################
# verify phase: independent full byte check
# #####################################################################

def cmd_verify(args):
    from bplustree import BPlusTree

    tree = BPlusTree(db_path(args.dir), order=50, value_size=32,
                     cache_size=64)
    for i in range(SAMPLES):
        expected = expected_online_content(i)
        actual = tree.get(i)
        assert actual == expected, 'content mismatch at sample {}'.format(i)
        rv = tree.scan(barcode(i))
        assert rv == (i, expected), 'barcode mismatch at {}'.format(barcode(i))
        assert tree.barcode_of(i) == barcode(i)
    assert list(tree.keys()) == list(range(SAMPLES))

    # The unpublished beta draft is still openable and consistent
    db = tree.open_draft(DRAFT_B)
    assert db.state == 'editing'
    for i in B_GROUP:
        assert db.get(i) == draft_b_content(i)
    for i in range(SAMPLES):
        expected = (draft_b_content(i) if i in B_GROUP else content(i))
        assert db.get(i) == expected, 'beta view at {}'.format(i)
        assert db.scan(barcode(i)) == (i, expected)

    da = tree.open_draft(DRAFT_A)
    assert da.is_published
    assert da.publish().samples == tuple(A_GROUP)
    tree.close()
    print('verify: all {} samples and barcodes match; beta draft intact; '
          'alpha publish result stable'.format(SAMPLES))


# #####################################################################
# orchestration with background disk sampler
# #####################################################################

def run_phase(phase, directory):
    script = os.path.abspath(__file__)
    cmd = [sys.executable, '-I', script, phase, '--dir', directory]
    env = dict(os.environ, PYTHONPATH=REPO_ROOT)
    subprocess.run(cmd, check=True, env=env)


def cmd_all(args):
    directory = args.dir
    if directory is None:
        directory = tempfile.mkdtemp(prefix='bplustree-drafts-stress-')
        print('using temporary directory {}'.format(directory))
    os.makedirs(directory, exist_ok=True)

    run_phase('setup', directory)

    disk_base = managed_disk_bytes(directory)
    peak = disk_base
    stop = threading.Event()

    def sample():
        nonlocal peak
        while not stop.is_set():
            try:
                cur = managed_disk_bytes(directory)
                if cur > peak:
                    peak = cur
            except OSError:
                pass
            time.sleep(0.02)

    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    try:
        run_phase('draft', directory)
        run_phase('publish', directory)
        run_phase('verify', directory)
    finally:
        stop.set()
        sampler.join(timeout=2)
        # One final sample after all children exited
        peak = max(peak, managed_disk_bytes(directory))

    delta = peak - disk_base
    print('-' * 72)
    print('disk base={:.2f} MiB  peak={:.2f} MiB  increment={:.2f} MiB '
          '(budget {} MiB)'.format(
              disk_base / 2**20, peak / 2**20, delta / 2**20,
              DISK_BUDGET // 2**20))
    assert delta <= DISK_BUDGET, (
        'disk budget exceeded: +{} bytes'.format(delta))
    print('DRAFT BUDGET OK: all files of the library peaked within +32 MiB')
    print('ALL DRAFT CHECKS PASSED')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('phase',
                        choices=('setup', 'draft', 'publish', 'verify', 'all'))
    parser.add_argument('--dir', default=None,
                        help='directory holding the database '
                             '(default: a fresh temporary directory)')
    args = parser.parse_args()
    if args.phase == 'all':
        cmd_all(args)
    else:
        globals()['cmd_' + args.phase](args)


if __name__ == '__main__':
    main()
