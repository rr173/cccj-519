"""Crash-recovery tests for incremental backup application.

A child process builds a standby and kills itself with os._exit() at a
carefully chosen point while replaying an increment. A fresh process then
reopens the same path and checks that it sees either the complete base
state or the complete target state, never a mix of content and barcode
ownership from different points in time. Confirmed increments stay
effective after the reopen, and re-submitting the same increment after an
unanswered attempt always reaches the target state.
"""
import os
import subprocess
import sys

import pytest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

CHILD_PRELUDE = """
import os, sys, site
sys.path.insert(0, {repo_root!r})
# -I disables the user site-packages where the dependencies may live
sys.path.append(site.getusersitepackages())
from bplustree import (
    BPlusTree, create_full_backup, create_incremental_backup,
    restore_full_backup, apply_incremental_backup, BackupMismatchError,
)

src, full_dir, inc_dir, standby = sys.argv[1:5]
""".format(repo_root=REPO_ROOT)

# Replays the increment pages inside one write transaction; the child code
# decides when to crash afterwards.
REPLAY_CODE = """
import json
import bplustree.backup as backup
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


def run_child(code, *args):
    full_code = CHILD_PRELUDE + code
    subprocess.run([sys.executable, '-I', '-c', full_code, *args],
                   check=True, timeout=180, cwd='/')


def read_state(path):
    """Reopen the standby in a fresh process and dump its visible state."""
    code = CHILD_PRELUDE + """
tree = BPlusTree(standby, order=8, value_size=16, cache_size=0)
out = []
for sample in (1, 2, 3, 4, 5, 50):
    out.append(repr(tree.get(sample)))
for barcode in ('B001', 'B002', 'B003', 'B004'):
    out.append(repr(tree.scan(barcode)))
out.append(repr(tree._mem.backup_id.hex()))
tree.close()
print('|'.join(out))
"""
    rv = subprocess.run(
        [sys.executable, '-I', '-c', code, '', '', '', path],
        check=True, timeout=180, cwd='/', stdout=subprocess.PIPE)
    return rv.stdout.decode().strip().split('|')


@pytest.fixture
def paths(tmp_path):
    return {
        'src': str(tmp_path / 'src.db'),
        'full': str(tmp_path / 'full'),
        'inc': str(tmp_path / 'inc'),
        'standby': str(tmp_path / 'standby.db'),
        'wrong_standby': str(tmp_path / 'wrong.db'),
        'full2': str(tmp_path / 'full2'),
    }


def build_backups(paths):
    run_child("""
tree = BPlusTree(src, order=8, value_size=16)
for i in range(1, 41):
    tree.insert(i, ('body-%04d-' % i).encode() * 4)
tree.submit_batch([
    {'sample': 1, 'barcode': 'B001'},
    {'sample': 2, 'barcode': 'B002'},
    {'sample': 3, 'barcode': 'B003'},
    {'sample': 4, 'barcode': 'B004'},
])
with tree.snapshot() as snap:
    create_full_backup(snap, full_dir)
tree.submit_batch([
    {'sample': 1, 'content': b'replaced-body-01'},
    {'sample': 2, 'content': b'replaced-body-02', 'barcode': 'B003'},
    {'sample': 3, 'barcode': 'B002'},
    {'sample': 4, 'barcode': None},
])
tree.insert(50, b'fresh-sample-50!!!')
tree.checkpoint()
with tree.snapshot() as snap:
    create_incremental_backup(snap, full_dir, inc_dir)
tree.close()
""", paths['src'], paths['full'], paths['inc'], paths['standby'])
    run_child("""
restore_full_backup(full_dir, standby)
""", paths['src'], paths['full'], paths['inc'], paths['standby'])


def target_state(paths):
    """The exact state the target snapshot committed."""
    rv = subprocess.run(
        [sys.executable, '-I', '-c', CHILD_PRELUDE + """
tree = BPlusTree(src, order=8, value_size=16)
out = []
for sample in (1, 2, 3, 4, 5, 50):
    out.append(repr(tree.get(sample)))
for barcode in ('B001', 'B002', 'B003', 'B004'):
    out.append(repr(tree.scan(barcode)))
print('|'.join(out))
tree.close()
""", paths['src'], paths['full'], paths['inc'], paths['standby']],
        check=True, timeout=180, cwd='/', stdout=subprocess.PIPE)
    return rv.stdout.decode().strip().split('|')


BASE_STATE = [
    repr(b'body-0001-body-0001-body-0001-body-0001-'),
    repr(b'body-0002-body-0002-body-0002-body-0002-'),
    repr(b'body-0003-body-0003-body-0003-body-0003-'),
    repr(b'body-0004-body-0004-body-0004-body-0004-'),
    repr(b'body-0005-body-0005-body-0005-body-0005-'),
    repr(None),
    repr((1, b'body-0001-body-0001-body-0001-body-0001-')),
    repr((2, b'body-0002-body-0002-body-0002-body-0002-')),
    repr((3, b'body-0003-body-0003-body-0003-body-0003-')),
    repr((4, b'body-0004-body-0004-body-0004-body-0004-')),
]


def test_clean_apply_reaches_target(paths):
    build_backups(paths)
    expected = target_state(paths)
    run_child("""
apply_incremental_backup(inc_dir, standby)
""", paths['src'], paths['full'], paths['inc'], paths['standby'])
    state = read_state(paths['standby'])
    assert state[:10] == expected
    # And the target marker, not the base marker, is persisted
    assert state[10] != '00' * 16


def test_crash_with_partial_wal_tail_keeps_base(paths):
    build_backups(paths)
    run_child("""
tree = BPlusTree(standby, order=8, value_size=16, cache_size=0)
""" + REPLAY_CODE + """
# The transaction committed, now tear the tail of the WAL away: the COMMIT
# frame and part of the last PAGE frame disappear, as if the process died
# mid-append
size = os.path.getsize(standby + '-wal')
with open(standby + '-wal', 'r+b') as f:
    f.truncate(size - 37)
os._exit(0)
""", paths['src'], paths['full'], paths['inc'], paths['standby'])
    # Recovery must discard the uncommitted tail and expose the full base
    state = read_state(paths['standby'])
    assert state[:10] == BASE_STATE
    # Re-submitting the same increment then reaches the target
    expected = target_state(paths)
    run_child("""
apply_incremental_backup(inc_dir, standby)
""", paths['src'], paths['full'], paths['inc'], paths['standby'])
    state = read_state(paths['standby'])
    assert state[:10] == expected


def test_crash_during_checkpoint_replays_to_target(paths):
    build_backups(paths)
    run_child("""
# Commit the increment through the WAL, then simulate a torn merge: every
# committed page is only partially written back to the tree file
tree = BPlusTree(standby, order=8, value_size=16, cache_size=0)
""" + REPLAY_CODE + """
mem = tree._mem
page_size = manifest['conf']['page_size']
wal = mem._wal
fd = mem._fd
for page in wal.committed_page_numbers():
    data = wal.read_committed_page(page)
    fd.seek(page * page_size)
    fd.write(data[:137])  # torn write: only a fraction of the page landed
os._exit(0)
""", paths['src'], paths['full'], paths['inc'], paths['standby'])
    expected = target_state(paths)
    state = read_state(paths['standby'])
    assert state[:10] == expected


def test_unanswered_apply_is_retriable(paths):
    build_backups(paths)
    expected = target_state(paths)
    # First attempt crashes before any commit
    run_child("""
tree = BPlusTree(standby, order=8, value_size=16, cache_size=0)
mem = tree._mem
with mem.write_transaction:
    mem.set_raw_page(9999, bytes(mem._tree_conf.page_size))
    os._exit(0)
""", paths['src'], paths['full'], paths['inc'], paths['standby'])
    state = read_state(paths['standby'])
    assert state[:10] == BASE_STATE
    # The same increment can simply be submitted again
    run_child("""
apply_incremental_backup(inc_dir, standby)
""", paths['src'], paths['full'], paths['inc'], paths['standby'])
    state = read_state(paths['standby'])
    assert state[:10] == expected


def test_mismatch_rejection_touches_nothing(paths):
    build_backups(paths)
    wrong = paths['wrong_standby']
    # Build a second, different full backup and its own standby
    run_child("""
tree = BPlusTree(src, order=8, value_size=16)
tree.submit_batch([{'sample': 5, 'content': b'different-state!!'}])
with tree.snapshot() as snap:
    create_full_backup(snap, full_dir)
tree.close()
restore_full_backup(full_dir, standby)
""", paths['src'], paths['full2'], paths['inc'], wrong)
    code = CHILD_PRELUDE + """
try:
    apply_incremental_backup(inc_dir, standby)
except BackupMismatchError:
    print('rejected')
else:
    raise SystemExit('increment was not rejected')
"""
    rv = subprocess.run(
        [sys.executable, '-I', '-c', code,
         paths['src'], paths['full'], paths['inc'], wrong],
        check=True, timeout=180, cwd='/', stdout=subprocess.PIPE)
    assert rv.stdout.decode().strip() == 'rejected'
    # The rejected standby remains fully openable and keeps its own state,
    # which is the second full backup's state (target changes plus its own
    # extra modification of sample 5)
    state = read_state(wrong)
    assert state[0] == repr(b'replaced-body-01')
    assert state[4] == repr(b'different-state!!')
    assert state[10] != '00' * 16
