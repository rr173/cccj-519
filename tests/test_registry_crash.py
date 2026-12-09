"""Crash-recovery tests for the barcode registry.

Each scenario runs a child process that kills itself with os._exit() at a
carefully chosen point, then reopens the database in a fresh process and
checks that confirmed barcode ownerships and contents recovered together,
that incompletely committed batches left no trace, and that scanning,
submitting and checkpointing keep working afterwards.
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
from bplustree import BPlusTree, BatchError

path = sys.argv[1]
""".format(repo_root=REPO_ROOT)


def run_child(code, path):
    """Run a crashing child process against the database at path."""
    full_code = CHILD_PRELUDE + code
    subprocess.run([sys.executable, '-I', '-c', full_code, path],
                   check=True, timeout=120, cwd='/')


def read_state(path):
    """Reopen the database in a child and dump its registry state."""
    code = CHILD_PRELUDE + """
tree = BPlusTree(path, order=8, value_size=16)
out = []
for sample in (17, 29, 31):
    out.append(repr(tree.get(sample)))
    out.append(repr(tree.barcode_of(sample)))
for barcode in ('A014', 'B220', 'C777'):
    rv = tree.scan(barcode)
    out.append(repr(rv))
tree.close()
print('|'.join(out))
"""
    rv = subprocess.run([sys.executable, '-I', '-c', code, path],
                        check=True, timeout=120, cwd='/',
                        stdout=subprocess.PIPE)
    return rv.stdout.decode().strip()


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / 'crash.db')


def create_db(path):
    """Create a database with two committed batches, without closing."""
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
tree.insert(17, b'content-of-17')
tree.insert(29, b'content-of-29')
tree.insert(31, b'content-of-31')
tree.submit_batch([
    {'sample': 17, 'barcode': 'A014'},
    {'sample': 29, 'barcode': 'B220'},
])
""", path)


def test_committed_batches_survive_kill(db_path):
    """Batches committed but never answered are effective after recovery."""
    create_db(db_path)  # the child simply exits without closing the tree
    state = read_state(db_path).split('|')
    assert state == [
        repr(b'content-of-17'), repr('A014'),
        repr(b'content-of-29'), repr('B220'),
        repr(b'content-of-31'), repr(None),
        repr((17, b'content-of-17')),
        repr((29, b'content-of-29')),
        repr(None),
    ]


def test_partial_wal_frame_is_discarded(db_path):
    """The last WAL record only partially landed: it must be ignored."""
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
tree.insert(17, b'content-of-17')
tree.insert(29, b'content-of-29')
tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
# A second batch commits, then garbage bytes of a third record land
tree.submit_batch([{'sample': 29, 'barcode': 'B220'}])
with open(path + '-wal', 'ab') as f:
    f.write(b'\\x01\\x02\\x03')  # partial frame header
os._exit(0)
""", db_path)
    state = read_state(db_path).split('|')
    assert state[1] == repr('A014')
    assert state[3] == repr('B220')


def test_partial_wal_page_frame_is_discarded(db_path):
    """A frame with a valid header but truncated page data is ignored."""
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
tree.insert(17, b'content-of-17')
tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
# Append what looks like the beginning of a PAGE frame, truncated
with open(path + '-wal', 'ab') as f:
    f.write(b'\\x01' + (5).to_bytes(4, 'little') + b'x' * 100)
os._exit(0)
""", db_path)
    state = read_state(db_path).split('|')
    assert state[0] == repr(b'content-of-17')
    assert state[1] == repr('A014')


def test_uncommitted_batch_leaves_no_trace(db_path):
    """A batch that crashed before committing exposes no change at all."""
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
tree.insert(17, b'content-of-17')
tree.insert(29, b'content-of-29')
tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
# Simulate a crash in the middle of a second batch: its pages are in the
# WAL but no COMMIT frame follows
tree._mem._wal.set_page(1, bytes(tree._tree_conf.page_size))
tree._mem._wal.set_page(2, bytes(tree._tree_conf.page_size))
os._exit(0)
""", db_path)
    state = read_state(db_path).split('|')
    assert state == [
        repr(b'content-of-17'), repr('A014'),
        repr(b'content-of-29'), repr(None),
        repr(None), repr(None),
        repr((17, b'content-of-17')),
        repr(None),
        repr(None),
    ]


def test_torn_checkpoint_is_repaired(db_path):
    """Data pages only partially written during a merge are replayed."""
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
tree.insert(17, b'content-of-17')
tree.insert(29, b'content-of-29')
tree.submit_batch([
    {'sample': 17, 'barcode': 'A014', 'content': b'new-17'},
    {'sample': 29, 'barcode': 'B220', 'content': b'new-29'},
])
# Simulate a crash in the middle of a checkpoint: every committed page is
# only partially written back to the tree file, the WAL is left in place
wal = tree._mem._wal
fd = tree._mem._fd
for page in wal.committed_page_numbers():
    data = wal.read_committed_page(page)
    fd.seek(page * tree._tree_conf.page_size)
    fd.write(data[:137])  # torn write: only a fraction of the page landed
os._exit(0)
""", db_path)
    state = read_state(db_path).split('|')
    # The confirmed barcode ownerships and contents recovered together
    assert state == [
        repr(b'new-17'), repr('A014'),
        repr(b'new-29'), repr('B220'),
        repr(None), repr(None),
        repr((17, b'new-17')),
        repr((29, b'new-29')),
        repr(None),
    ]


def test_corrupted_checkpoint_page_is_replayed(db_path):
    """Garbage written to a data page during a merge is fixed by the WAL."""
    run_child("""
import random
tree = BPlusTree(path, order=8, value_size=16)
tree.insert(17, b'content-of-17')
tree.submit_batch([{'sample': 17, 'barcode': 'A014', 'content': b'new-17'}])
wal = tree._mem._wal
fd = tree._mem._fd
rng = random.Random(42)
for page in wal.committed_page_numbers():
    fd.seek(page * tree._tree_conf.page_size)
    fd.write(rng.randbytes(512))  # garbage over the first part of the page
os._exit(0)
""", db_path)
    state = read_state(db_path).split('|')
    assert state[0] == repr(b'new-17')
    assert state[1] == repr('A014')
    assert state[6] == repr((17, b'new-17'))


def test_database_usable_after_recovery(db_path):
    """After a crash, scanning, submitting and merging keep working."""
    create_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
# Scanning works right after recovery
assert tree.scan('A014') == (17, b'content-of-17')
# Submitting works
tree.submit_batch([
    {'sample': 31, 'barcode': 'C777', 'content': b'new-31'},
    {'sample': 17, 'barcode': None},
])
# Merging works
tree.checkpoint()
assert tree.scan('C777') == (31, b'new-31')
assert tree.scan('A014') is None
tree.close()
""", db_path)
    state = read_state(db_path).split('|')
    assert state == [
        repr(b'content-of-17'), repr(None),
        repr(b'content-of-29'), repr('B220'),
        repr(b'new-31'), repr('C777'),
        repr(None),
        repr((29, b'content-of-29')),
        repr((31, b'new-31')),
    ]


def test_crash_during_checkpoint_with_snapshot(db_path):
    """A crash during a merge with open snapshots recovers cleanly and
    leaves no segment files behind."""
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
tree.insert(17, b'content-of-17')
tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
snap = tree.snapshot()
tree.submit_batch([{'sample': 17, 'barcode': 'B220', 'content': b'new-17'}])
tree.checkpoint()
assert snap.scan('A014') == (17, b'content-of-17')
assert tree.scan('B220') == (17, b'new-17')
# Crash with the snapshot still open and the segment file on disk
os._exit(0)
""", db_path)
    # The checkpoint retired the old WAL into a segment and left a fresh,
    # empty WAL behind
    assert os.path.getsize(db_path + '-wal') == 4
    segments = [f for f in os.listdir(os.path.dirname(db_path))
                if '.seg-' in f]
    assert segments, 'expected a leftover segment file'
    state = read_state(db_path).split('|')
    assert state[0] == repr(b'new-17')
    assert state[1] == repr('B220')
    # The stale segment was cleaned up at open
    segments = [f for f in os.listdir(os.path.dirname(db_path))
                if '.seg-' in f]
    assert segments == []
