#!/usr/bin/env python3
"""可复跑验证：异地备份/恢复的快照一致性、8 MiB 增量预算与崩溃恢复。

对应任务书的异地换签场景：

  setup    —— 在源库建立 2048 份样品，每份 32 KiB 独立、难压缩正文，
              每份都登记唯一条码，正常合并（checkpoint）后关闭。
  transfer —— 源库重开，先打开读事务 snap1 并生成完整备份；保持
              snap1 打开的同时替换 8 份正文、互换其中两份的条码、解绑
              一份并新增 1 份同规格样品，期间可以继续确认写批并完成
              WAL 合并；再打开读事务 snap2，以完整备份为基准生成增量。
              断言用于增量传输的全部新增文件合计 <= 8 MiB，且两份
              备份各自只反映对应读事务打开时的状态。
  restore  —— 仅凭完整备份在“异地”建成基准库，逐样品哈希、逐条码核对
              与 snap1 一致；应用配套增量后再核对与 snap2 完全一致，
              包括新增样品、正文替换、条码互换与解绑；核对完成后备用
              库仍可按原有方式读写。
  crash    —— 子进程在增量应用过程中分别制造“日志尾部只写了一部分”
              和“数据页只落下了一部分”两类崩溃；重开后必须是完整的
              基准状态或完整的目标状态；已应答的增量重开后生效，未
              应答时重复提交同一份增量最终到达目标状态。
  mismatch —— 把增量交给从另一份不同状态的完整备份恢复出的库，必须
              明确拒绝且被拒绝的库仍可正常打开和读取。

用法：
  python3 scripts/verify_backup.py all|setup|transfer|restore|crash|mismatch
                                  [--dir DIR]
"""
import argparse
import glob
import hashlib
import json
import os
import site
import subprocess
import sys
import tempfile

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# Keep the script runnable with "python3 -I": put the repo and the user
# site-packages (rwlock, cachetools) on the import path explicitly.
sys.path.insert(0, REPO_ROOT)
sys.path.append(site.getusersitepackages())

SAMPLES = 2048
CONTENT_SIZE = 32 * 1024
REPLACED = 8
TRANSFER_BUDGET = 8 * 1024 * 1024

BASELINE_SEED = 0xB4C0_0000
REPLACE_SEED = 0x1C11_0000
NEW_SAMPLE = SAMPLES + 1

# Two of the replaced samples swap their barcodes in one batch
SWAP_A = 2
SWAP_B = 5
UNBIND_SAMPLE = 300

# Samples whose exact full bytes are dumped (all other samples are covered
# by SHA-256 hashes of their exact content)
WATCHED_SAMPLES = tuple(range(1, REPLACED + 1)) + (NEW_SAMPLE,)


def content(seed, i):
    import random
    return random.Random(seed + i).randbytes(CONTENT_SIZE)


def barcode(i):
    return 'SMP{:04d}'.format(i)


def paths(directory):
    return {
        'src': os.path.join(directory, 'source', 'samples.db'),
        'full': os.path.join(directory, 'full-backup'),
        'inc': os.path.join(directory, 'increment'),
        'standby': os.path.join(directory, 'standby', 'samples.db'),
        'full2': os.path.join(directory, 'full-backup-2'),
        'wrong': os.path.join(directory, 'wrong-standby', 'samples.db'),
        'snap1': os.path.join(directory, 'snap1.json'),
        'snap2': os.path.join(directory, 'snap2.json'),
    }


def backup_file_bytes(directory):
    """备份目录内全部新增文件按字节长度合计。"""
    return sum(
        os.path.getsize(os.path.join(directory, name))
        for name in os.listdir(directory)
    )


def dump_snapshot(snapshot, output_path):
    """转储一个仍打开的读事务看到的全部线上键、正文哈希与条码。"""
    watched = set(WATCHED_SAMPLES)
    hashes = []
    full = {}
    for key in snapshot.keys():
        value = snapshot.get(key)
        hashes.append((key, hashlib.sha256(value).hexdigest()))
        if key in watched:
            full[key] = value.hex()
    barcodes = {str(k): snapshot.barcode_of(k) for k, _ in hashes}
    scan_codes = (barcode(SWAP_A), barcode(SWAP_B),
                  barcode(UNBIND_SAMPLE), barcode(NEW_SAMPLE))
    scans = {}
    for code in scan_codes:
        rv = snapshot.scan(code)
        scans[code] = (None if rv is None
                       else [rv[0], hashlib.sha256(rv[1]).hexdigest()])
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump({'hashes': hashes, 'full': full,
                   'barcodes': barcodes, 'scans': scans}, f)


def cmd_setup(args):
    from bplustree import BPlusTree

    p = paths(args.dir)
    os.makedirs(os.path.dirname(p['src']), exist_ok=True)
    for stale in glob.glob(p['src'] + '*'):
        if os.path.isfile(stale):
            os.unlink(stale)

    tree = BPlusTree(p['src'], order=50, value_size=32)
    tree.batch_insert(
        (i, content(BASELINE_SEED, i)) for i in range(1, SAMPLES + 1))
    tree.submit_batch([
        {'sample': i, 'barcode': barcode(i)}
        for i in range(1, SAMPLES + 1)
    ])
    tree.checkpoint()
    tree.close()
    print('setup: {} samples x {} KiB merged at {}'.format(
        SAMPLES, CONTENT_SIZE // 1024, p['src']))


def cmd_transfer(args):
    from bplustree import (
        BPlusTree, create_full_backup,
        create_incremental_backup)

    p = paths(args.dir)
    tree = BPlusTree(p['src'], order=50, value_size=32)

    # First read transaction: the full backup reflects this exact state
    snap1 = tree.snapshot()
    create_full_backup(snap1, p['full'])
    full_bytes = backup_file_bytes(p['full'])

    # The source keeps confirming write batches while snap1 is held
    replaced = list(range(1, REPLACED + 1))
    barcodes = {
        SWAP_A: barcode(SWAP_B),
        SWAP_B: barcode(SWAP_A),
        UNBIND_SAMPLE: None,
    }
    ops = [
        {'sample': i,
         'content': content(REPLACE_SEED, i),
         **({'barcode': barcodes[i]} if i in barcodes else {})}
        for i in replaced
    ]
    # The unbound sample is not among the replaced ones
    ops.append({'sample': UNBIND_SAMPLE, 'barcode': None})
    tree.submit_batch(ops)
    tree.insert(NEW_SAMPLE, content(REPLACE_SEED, NEW_SAMPLE))
    tree.checkpoint()  # WAL merge while snap1 remains open

    # A later read transaction anchors the increment
    snap2 = tree.snapshot()
    create_incremental_backup(snap2, p['full'], p['inc'])

    inc_bytes = backup_file_bytes(p['inc'])
    print('full backup: {} bytes ({:.1f} MiB)'.format(
        full_bytes, full_bytes / 1048576))
    print('increment:   {} bytes ({:.2f} MiB)'.format(
        inc_bytes, inc_bytes / 1048576))
    assert inc_bytes <= TRANSFER_BUDGET, (
        'increment {} bytes exceeds the {} MiB transfer budget'.format(
            inc_bytes, TRANSFER_BUDGET // 1048576))

    # Persist what each read transaction saw while it is still open, for
    # fully offline comparison at the standby site
    dump_snapshot(snap1, p['snap1'])
    dump_snapshot(snap2, p['snap2'])

    # The held read transactions still disagree as required
    assert snap1.get(SWAP_A) == content(BASELINE_SEED, SWAP_A)
    assert snap2.get(SWAP_A) == content(REPLACE_SEED, SWAP_A)
    assert snap1.barcode_of(SWAP_A) == barcode(SWAP_A)
    assert snap2.barcode_of(SWAP_A) == barcode(SWAP_B)
    assert snap1.barcode_of(UNBIND_SAMPLE) == barcode(UNBIND_SAMPLE)
    assert snap2.barcode_of(UNBIND_SAMPLE) is None
    assert NEW_SAMPLE not in snap1
    assert snap2.get(NEW_SAMPLE) == content(REPLACE_SEED, NEW_SAMPLE)

    snap1.close()
    snap2.close()
    tree.close()
    print('transfer: budget OK, both snapshots frozen at their open time')


def _load(path):
    with open(path, 'r', encoding='utf-8') as f:
        return json.load(f)


def _assert_matches_dump(tree, dump, label):
    keys = list(tree.keys())
    assert len(keys) == len(dump['hashes']), label
    for key, expected_hash in dump['hashes']:
        value = tree.get(key)
        assert hashlib.sha256(value).hexdigest() == expected_hash, label
        if str(key) in dump['full']:
            assert value.hex() == dump['full'][str(key)], label
    for key, expected in dump['barcodes'].items():
        assert tree.barcode_of(int(key)) == expected, label
    for code, pair in dump['scans'].items():
        rv = tree.scan(code)
        if pair is None:
            assert rv is None, label
        else:
            sample, value_hash = pair
            assert rv[0] == sample, label
            assert hashlib.sha256(rv[1]).hexdigest() == value_hash, label


def cmd_restore(args):
    from bplustree import (
        BPlusTree, restore_full_backup,
        apply_incremental_backup)

    p = paths(args.dir)
    os.makedirs(os.path.dirname(p['standby']), exist_ok=True)

    # Base standby built from the full backup alone, with no source access
    restore_full_backup(p['full'], p['standby'])
    tree = BPlusTree(p['standby'], order=50, value_size=32)
    _assert_matches_dump(tree, _load(p['snap1']), 'base standby')
    tree.close()

    apply_incremental_backup(p['inc'], p['standby'])
    tree = BPlusTree(p['standby'], order=50, value_size=32)
    _assert_matches_dump(tree, _load(p['snap2']), 'target standby')

    # Explicit spot checks of every required change type
    for i in range(1, REPLACED + 1):
        assert tree.get(i) == content(REPLACE_SEED, i)
    assert tree.barcode_of(SWAP_A) == barcode(SWAP_B)
    assert tree.barcode_of(SWAP_B) == barcode(SWAP_A)
    assert tree.scan(barcode(SWAP_A)) == (
        SWAP_B, content(REPLACE_SEED, SWAP_B))
    assert tree.barcode_of(UNBIND_SAMPLE) is None
    assert tree.scan(barcode(UNBIND_SAMPLE)) is None
    assert tree.get(NEW_SAMPLE) == content(REPLACE_SEED, NEW_SAMPLE)
    assert tree.barcode_of(NEW_SAMPLE) is None

    # The restored library stays read/writable through the regular API
    tree.insert(NEW_SAMPLE + 1, b'standby-local-write')
    tree.submit_batch([{'sample': NEW_SAMPLE + 1,
                        'barcode': 'LOCAL1'}])
    tree.checkpoint()
    tree.close()
    tree = BPlusTree(p['standby'], order=50, value_size=32)
    assert tree.scan('LOCAL1') == (
        NEW_SAMPLE + 1, b'standby-local-write')
    tree.close()
    print('restore: base and target states verified, standby read/writable')


def _crash_child(code, p):
    prelude = """
import json, os, site, sys
sys.path.insert(0, {repo!r})
sys.path.append(site.getusersitepackages())
import bplustree.backup as backup
from bplustree import BPlusTree

standby, inc_dir = sys.argv[1], sys.argv[2]
""".format(repo=REPO_ROOT)
    subprocess.run([sys.executable, '-I', '-c', prelude + code,
                    p['standby'], p['inc']],
                   check=True, timeout=600, cwd='/')


def _standby_state(p):
    """Reopen the standby in a fresh process and return its visible state."""
    code = """
import json, site, sys
sys.path.insert(0, {repo!r})
sys.path.append(site.getusersitepackages())
from bplustree import BPlusTree

tree = BPlusTree(sys.argv[1], order=50, value_size=32)
out = {{
    'len': len(tree),
    'swap_a_barcode': tree.barcode_of({swap_a}),
    'unbind_barcode': tree.barcode_of({unbind}),
    'new_sample': (None if tree.get({new}) is None
                   else tree.get({new}).hex()),
    'replaced_1': tree.get(1).hex(),
    'marker': tree._mem.backup_id.hex(),
}}
tree.close()
sys.stdout.write(json.dumps(out))
""".format(repo=REPO_ROOT, swap_a=SWAP_A, unbind=UNBIND_SAMPLE,
           new=NEW_SAMPLE)
    rv = subprocess.run(
        [sys.executable, '-I', '-c', code, p['standby']],
        check=True, timeout=600, cwd='/', stdout=subprocess.PIPE)
    return json.loads(rv.stdout.decode())


def _reset_standby(p):
    from bplustree import restore_full_backup
    for stale in glob.glob(p['standby'] + '*'):
        if os.path.isfile(stale):
            os.unlink(stale)
    restore_full_backup(p['full'], p['standby'])


REPLAY_BODY = """
with open(os.path.join(inc_dir, 'manifest.json')) as f:
    manifest = json.load(f)
page_size = manifest['conf']['page_size']
with tree._mem.write_transaction:
    for page, data in backup._iter_page_frames(
            os.path.join(inc_dir, backup.PAGES_NAME), page_size):
        tree._mem.set_raw_page(page, data)
    tree._mem.set_backup_id(
        bytes.fromhex(manifest['backup_id']), roots=manifest['roots'])
"""


def cmd_crash(args):
    from bplustree import apply_incremental_backup

    p = paths(args.dir)

    # --- Scenario A: only part of the WAL tail landed -------------------
    _reset_standby(p)
    _crash_child("""
tree = BPlusTree(standby, order=50, value_size=32, cache_size=0)
mem = tree._mem
""" + REPLAY_BODY + """
size = os.path.getsize(standby + '-wal')
with open(standby + '-wal', 'r+b') as f:
    f.truncate(size - 37)
os._exit(0)
""", p)
    state = _standby_state(p)
    assert state['len'] == SAMPLES
    assert state['new_sample'] is None
    assert state['unbind_barcode'] == barcode(UNBIND_SAMPLE)
    assert state['replaced_1'] == content(BASELINE_SEED, 1).hex()
    # Resubmitting the same increment after the unanswered attempt works
    apply_incremental_backup(p['inc'], p['standby'])
    state = _standby_state(p)
    assert state['len'] == SAMPLES + 1
    assert state['new_sample'] == content(REPLACE_SEED, NEW_SAMPLE).hex()
    assert state['swap_a_barcode'] == barcode(SWAP_B)
    assert state['unbind_barcode'] is None
    assert state['replaced_1'] == content(REPLACE_SEED, 1).hex()

    # --- Scenario B: data pages only partially landed during merge ------
    _reset_standby(p)
    _crash_child("""
tree = BPlusTree(standby, order=50, value_size=32, cache_size=0)
mem = tree._mem
""" + REPLAY_BODY + """
wal = mem._wal
fd = mem._fd
for page in wal.committed_page_numbers():
    data = wal.read_committed_page(page)
    fd.seek(page * page_size)
    fd.write(data[:137])
os._exit(0)
""", p)
    # The committed WAL replays the complete target state on reopen
    state = _standby_state(p)
    assert state['len'] == SAMPLES + 1
    assert state['swap_a_barcode'] == barcode(SWAP_B)
    assert state['unbind_barcode'] is None
    assert state['new_sample'] == content(REPLACE_SEED, NEW_SAMPLE).hex()
    # Re-applying after success is an idempotent no-op
    apply_incremental_backup(p['inc'], p['standby'])
    assert _standby_state(p) == state
    print('crash: torn WAL and torn data-page recovery both correct')


def cmd_mismatch(args):
    from bplustree import (
        BPlusTree, BackupMismatchError, create_full_backup,
        restore_full_backup, apply_incremental_backup)

    p = paths(args.dir)
    # A different full backup from a different state of the source
    tree = BPlusTree(p['src'], order=50, value_size=32)
    diverged = b'diverged-state!!'.ljust(CONTENT_SIZE, b'#')
    tree.submit_batch([{'sample': 7, 'content': diverged}])
    with tree.snapshot() as snap:
        create_full_backup(snap, p['full2'])
    tree.close()

    os.makedirs(os.path.dirname(p['wrong']), exist_ok=True)
    for stale in glob.glob(p['wrong'] + '*'):
        if os.path.isfile(stale):
            os.unlink(stale)
    restore_full_backup(p['full2'], p['wrong'])

    try:
        apply_incremental_backup(p['inc'], p['wrong'])
    except BackupMismatchError as exc:
        print('mismatch rejected: {}'.format(exc))
    else:
        raise AssertionError('increment on a wrong base was not rejected')

    # The rejected standby is still fully openable and keeps its state
    tree = BPlusTree(p['wrong'], order=50, value_size=32)
    assert tree.get(7) == diverged
    assert tree.barcode_of(SWAP_A) == barcode(SWAP_B)
    tree.close()
    print('mismatch: wrong-base increment refused, standby intact')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('stage',
                        choices=['all', 'setup', 'transfer', 'restore',
                                 'crash', 'mismatch'])
    parser.add_argument('--dir', default=tempfile.mkdtemp(prefix='bpt-bkp-'))
    args = parser.parse_args()

    if args.stage == 'all':
        ordered = [cmd_setup, cmd_transfer, cmd_restore, cmd_crash,
                   cmd_mismatch]
    else:
        ordered = {
            'setup': [cmd_setup],
            'transfer': [cmd_transfer],
            'restore': [cmd_restore],
            'crash': [cmd_crash],
            'mismatch': [cmd_mismatch],
        }[args.stage]
    for stage in ordered:
        stage(args)
    print('all stages passed in {}'.format(args.dir))


if __name__ == '__main__':
    main()
