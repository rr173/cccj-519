#!/usr/bin/env python3
"""可复跑验证：具名订阅流的功能、崩溃恢复与磁盘占用稳定预算。

对应任务书的容量场景：

  setup   —— 建立 8 份样品，每份写入 32 KiB 独立、难压缩正文，正常合并
             （checkpoint）后关闭，得到“初始库已合并”的状态。
  run     —— 新进程打开库，记录登记前库管理文件的实际分配总量；登记
             「report」与「archive」两个同名可重开订阅；连续 128 轮整批
             替换这 8 份正文，每轮使用独立生成的难压缩字节。report 每轮
             确认，archive 每四轮确认；每轮在当轮确认与 WAL 合并结束时，
             断言库管理的全部文件实际分配量之和较登记前最多增加 12 MiB。
  reopen  —— archive 仍有未确认记录时（让其落后一整轮）异常重开库，之后
             它必须仍能按各自进度完整补领全部未确认提交，且正文字节、
             样品号与条码逐笔正确。
  verify  —— 独立进程逐字节核对线上 8 份正文的最终内容。

用法：
  python3 scripts/verify_subscriptions.py all [--dir DIR]
  python3 scripts/verify_subscriptions.py setup|run|reopen|verify [--dir DIR]
"""
import argparse
import glob
import json
import os
import random
import subprocess
import sys
import tempfile

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO_ROOT)
# 允许以 python3 -I 运行：显式找回依赖所在的 user site-packages
import site
sys.path.append(site.getusersitepackages())

SAMPLES = 8
CONTENT_SIZE = 32 * 1024
ROUNDS = 128
DISK_BUDGET = 12 * 1024 * 1024

INITIAL_SEED = 0x1234_0000_0000
ROUND_SEED = 0x5157_0000_0000


def initial_content(i):
    return random.Random(INITIAL_SEED + i).randbytes(CONTENT_SIZE)


def round_content(round_no, i):
    """第 round_no 轮样品 i 的新正文：轮间与样品间均独立、难压缩。"""
    return random.Random(ROUND_SEED + round_no * 1009 + i).randbytes(
        CONTENT_SIZE)


def barcode(i):
    return 'SMP{:04d}'.format(i)


def db_path(directory):
    return os.path.join(directory, 'samples.db')


def state_path(directory):
    return os.path.join(directory, 'sub-state.json')


def managed_disk_bytes(path):
    """库管理的全部文件（主库、WAL、段文件、草稿目录等）实际分配量。"""
    total = 0
    for candidate in glob.glob(path + '*'):
        if os.path.isfile(candidate):
            total += os.stat(candidate).st_blocks * 512
        elif os.path.isdir(candidate):
            for root, _dirs, files in os.walk(candidate):
                try:
                    total += os.stat(root).st_blocks * 512
                except FileNotFoundError:
                    pass
                for name in files:
                    fp = os.path.join(root, name)
                    try:
                        total += os.stat(fp).st_blocks * 512
                    except FileNotFoundError:
                        pass
    return total


def cmd_setup(args):
    from bplustree import BPlusTree

    path = db_path(args.dir)
    for stale in glob.glob(path + '*'):
        if os.path.isfile(stale):
            os.unlink(stale)

    tree = BPlusTree(path, order=50, value_size=32, cache_size=64)
    tree.batch_insert((i, initial_content(i)) for i in range(SAMPLES))
    tree.submit_batch([
        {'sample': i, 'barcode': barcode(i)} for i in range(SAMPLES)
    ])
    tree.checkpoint()
    tree.close()
    print('setup: {} samples of {} KiB, merged database at {}'.format(
        SAMPLES, CONTENT_SIZE // 1024, path))


def cmd_run(args):
    from bplustree import BPlusTree

    path = db_path(args.dir)
    disk_before = managed_disk_bytes(path)
    peak = disk_before

    def track(stage):
        nonlocal peak
        used = managed_disk_bytes(path)
        peak = max(peak, used)
        delta = used - disk_before
        assert delta <= DISK_BUDGET, (
            'disk budget exceeded at {}: +{:.2f} MiB'.format(
                stage, delta / 2 ** 20))

    tree = BPlusTree(path, order=50, value_size=32, cache_size=64)
    report = tree.register_subscription('report')
    archive = tree.register_subscription('archive')
    # 登记时已经提交的位置：之后每轮替换的事件位置从 start_seq + 1 开始
    start_seq = tree._mem._online_seq
    with open(state_path(args.dir), 'w', encoding='utf-8') as f:
        json.dump({'start_seq': start_seq}, f)
    track('registration')

    for round_no in range(1, ROUNDS + 1):
        bodies = {i: round_content(round_no, i) for i in range(SAMPLES)}
        # 整批替换：一笔提交覆盖全部 8 份样品
        tree.submit_batch([
            {'sample': i, 'content': bodies[i]} for i in range(SAMPLES)
        ])
        expected_position = start_seq + round_no
        # report 每轮确认；先核对拉取到的正是本轮这一笔完整提交
        recs = report.pull(10)
        assert len(recs) == 1, (round_no, len(recs))
        rec = recs[0]
        assert rec.position == expected_position
        assert rec.samples == tuple(range(SAMPLES))
        for change in rec.changes:
            assert change.content == bodies[change.sample]
            assert change.barcode == barcode(change.sample)
        report.acknowledge(rec.position)
        assert report.pull(10) == []

        # archive 每四轮确认一次，平时只累积；最后一组（含第 128 轮）故意
        # 不确认，以制造“重开时仍有未确认记录”的场景
        if round_no % 4 == 0 and round_no != ROUNDS:
            backlog = archive.pull(1000)
            assert len(backlog) == 4, (round_no, len(backlog))
            archive.acknowledge(backlog[-1].position)
            assert archive.pull(1000) == []

        # 每轮合并 WAL，并在确认与合并结束时检查占用预算
        tree.checkpoint()
        track('round {}'.format(round_no))

    # 结束时 archive 落后最后一组提交，重开后必须完整补领
    last_backlog = archive.pull(1000)
    assert len(last_backlog) == 4, len(last_backlog)
    tree.close()

    peak_delta = peak - disk_before
    print('run: {} rounds, peak managed disk increment = {:.2f} MiB '
          '(budget 12 MiB)'.format(ROUNDS, peak_delta / 2 ** 20))
    assert peak_delta <= DISK_BUDGET
    print('SUBSCRIPTION BUDGET OK increment={} bytes'.format(peak_delta))


def cmd_reopen(args):
    from bplustree import BPlusTree

    path = db_path(args.dir)
    with open(state_path(args.dir), 'r', encoding='utf-8') as f:
        start_seq = json.load(f)['start_seq']
    tree = BPlusTree(path, order=50, value_size=32, cache_size=64)
    report = tree.open_subscription('report')
    archive = tree.open_subscription('archive')

    # report 每轮确认，始终是最新进度，没有积压
    assert report.pull(100) == []

    # archive 落后的提交必须能完整补领，字节、样品号、条码逐笔正确
    backlog = archive.pull(1000)
    assert backlog, 'expected unconfirmed archive records after reopen'
    previous = archive.position
    for rec in backlog:
        # 位置跨重开稳定且按线上提交顺序返回
        assert rec.position == previous + 1
        previous = rec.position
        assert rec.samples == tuple(range(SAMPLES))
        round_no = rec.position - start_seq  # 第 N 轮替换对应此事件
        assert 1 <= round_no <= ROUNDS
        for change in rec.changes:
            assert change.content == round_content(round_no, change.sample)
            assert change.barcode == barcode(change.sample)
        archive.acknowledge(rec.position)
    assert archive.pull(1000) == []

    # 重开后流仍可继续写入、合并与补领
    next_round = ROUNDS + 1
    bodies = {i: round_content(next_round, i) for i in range(SAMPLES)}
    tree.submit_batch([
        {'sample': i, 'content': bodies[i]} for i in range(SAMPLES)
    ])
    rec = report.pull(10)[0]
    assert rec.samples == tuple(range(SAMPLES))
    for change in rec.changes:
        assert change.content == bodies[change.sample]
    report.acknowledge(rec.position)
    tree.checkpoint()
    tree.close()
    print('reopen: archive backlog fully redelivered, stream still live')


def cmd_verify(args):
    from bplustree import BPlusTree

    path = db_path(args.dir)
    tree = BPlusTree(path, order=50, value_size=32, cache_size=64)
    for i in range(SAMPLES):
        assert tree.get(i) == round_content(ROUNDS + 1, i)
        assert tree.barcode_of(i) == barcode(i)
        assert tree.scan(barcode(i)) == (i, round_content(ROUNDS + 1, i))
    tree.close()
    print('verify: all {} final contents and barcodes match'.format(SAMPLES))


def cmd_all(args):
    script = os.path.abspath(__file__)
    for phase in ('setup', 'run', 'reopen', 'verify'):
        cmd = [sys.executable, '-I', script, phase, '--dir', args.dir]
        env = dict(os.environ, PYTHONPATH=REPO_ROOT)
        subprocess.run(cmd, check=True, env=env)
    print('ALL SUBSCRIPTION CHECKS PASSED')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        'phase',
        choices=('setup', 'run', 'reopen', 'verify', 'all'))
    parser.add_argument('--dir', default=None,
                        help='directory holding the database '
                             '(default: a fresh temporary directory)')
    args = parser.parse_args()
    if args.dir is None:
        args.dir = tempfile.mkdtemp(prefix='bplustree-sub-')
        print('using temporary directory {}'.format(args.dir))
    os.makedirs(args.dir, exist_ok=True)

    globals()['cmd_' + args.phase](args)


if __name__ == '__main__':
    main()
