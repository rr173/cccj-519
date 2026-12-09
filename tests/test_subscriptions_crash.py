"""Crash-recovery tests for named commit-stream subscriptions.

Each scenario runs a child process that kills itself with ``os._exit()`` at
a carefully chosen point (a torn WAL tail, a partially merged data page or a
transaction that never reached its commit frame), then reopens the database
in a fresh process and checks that:

* every write and acknowledgement that had answered successfully survived,
* only fully committed transactions took effect,
* each recovered online change and its subscription event appear together,
* both subscribers can keep pulling from their own confirmed positions.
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
from bplustree import BPlusTree

path = sys.argv[1]
""".format(repo_root=REPO_ROOT)


def run_child(code, path):
    full_code = CHILD_PRELUDE + code
    subprocess.run([sys.executable, '-I', '-c', full_code, path],
                   check=True, timeout=120, cwd='/')


def pull_state(path):
    """Reopen in a child and dump both subscribers' remaining positions."""
    code = CHILD_PRELUDE + """
import json
tree = BPlusTree(path, order=8, value_size=16)
out = {}
for name in ('report', 'archive'):
    sub = tree.open_subscription(name)
    recs = sub.pull(1000)
    out[name] = {
        'position': sub.position,
        'remaining': [r.position for r in recs],
        'records': [
            {'position': r.position,
             'samples': list(r.samples),
             'changes': [
                 {'sample': c.sample, 'barcode': c.barcode,
                  'content_len': len(c.content)}
                 for c in r.changes]}
            for r in recs
        ],
    }
print(json.dumps(out, sort_keys=True))
tree.close()
"""
    rv = subprocess.run([sys.executable, '-I', '-c', code, path],
                        check=True, timeout=120, cwd='/',
                        stdout=subprocess.PIPE)
    import json
    return json.loads(rv.stdout.decode().strip())


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / 'sub-crash.db')


def create_subscribed_db(path):
    """Two samples, two subscribers, report partially confirmed."""
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
tree.insert(17, b'content-of-17')
tree.insert(29, b'content-of-29')
report = tree.register_subscription('report')
archive = tree.register_subscription('archive')
tree[17] = b'B' * 17
tree[17] = b'C' * 17
recs = report.pull(100)
report.acknowledge(recs[0].position)
""", path)


def test_committed_events_and_acks_survive_kill(db_path):
    create_subscribed_db(db_path)
    state = pull_state(db_path)
    # Report confirmed the first overwrite (position 3) and still has the rest
    assert state['report']['position'] == 3
    assert state['report']['remaining'] == [4]
    # Archive never confirmed anything and receives the full stream
    assert state['archive']['position'] == 0
    assert state['archive']['remaining'] == [3, 4]
    record = state['archive']['records'][-1]
    assert record['samples'] == [17]
    assert record['changes'][0]['content_len'] == 17


def test_torn_wal_tail_is_discarded(db_path):
    create_subscribed_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
report = tree.open_subscription('report')
tree[17] = b'D' * 17
rec = report.pull(100)[-1]
report.acknowledge(rec.position)
# Garbage bytes of a never-completed frame land after the committed records
with open(path + '-wal', 'ab') as f:
    f.write(b'\\x01\\x02\\x03')
os._exit(0)
""", db_path)
    state = pull_state(db_path)
    # Positions 3 and 4 confirmed earlier, position 5 confirmed here, and the
    # torn frame created no position 6
    assert state['report']['position'] == 5
    assert state['report']['remaining'] == []
    assert state['archive']['remaining'] == [3, 4, 5]
    assert state['archive']['records'][-1]['changes'][0][
        'content_len'] == 17


def test_uncommitted_transaction_leaves_no_event(db_path):
    create_subscribed_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
# Raw WAL pages without a COMMIT frame: the transaction never landed
tree._mem._wal.set_page(1, bytes(tree._tree_conf.page_size))
tree._mem._wal.set_page(2, bytes(tree._tree_conf.page_size))
os._exit(0)
""", db_path)
    state = pull_state(db_path)
    assert state['archive']['remaining'] == [3, 4]
    assert tree_get(db_path, 17) == b'C' * 17


def tree_get(path, sample):
    code = CHILD_PRELUDE + """
tree = BPlusTree(path, order=8, value_size=16)
print(repr(tree.get(%d)))
tree.close()
""" % sample
    rv = subprocess.run([sys.executable, '-I', '-c', code, path],
                        check=True, cwd='/', stdout=subprocess.PIPE)
    return eval(rv.stdout.decode().strip())


def test_torn_checkpoint_is_repaired_and_events_redelivered(db_path):
    create_subscribed_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
tree.submit_batch([
    {'sample': 17, 'barcode': 'A014', 'content': b'new-17' * 2},
    {'sample': 29, 'barcode': 'B220'},
])
# Simulate a crash in the middle of merging: committed pages are only
# partially written back, the WAL is left in place for replay
wal = tree._mem._wal
fd = tree._mem._fd
for page in wal.committed_page_numbers():
    data = wal.read_committed_page(page)
    fd.seek(page * tree._tree_conf.page_size)
    fd.write(data[:97])
os._exit(0)
""", db_path)
    state = pull_state(db_path)
    # The batch (position 5) recovered together with its event
    assert state['archive']['remaining'] == [3, 4, 5]
    last = state['archive']['records'][-1]
    assert last['position'] == 5 and last['samples'] == [17, 29]
    by_sample = {c['sample']: c for c in last['changes']}
    assert by_sample[17]['barcode'] == 'A014'
    assert by_sample[17]['content_len'] == len(b'new-17' * 2)
    assert by_sample[29]['barcode'] == 'B220'
    assert tree_get(db_path, 17) == b'new-17' * 2


def test_recovered_change_and_event_are_atomic(db_path):
    """An online change visible after recovery must also be pullable."""
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
tree.insert(17, b'first')
sub = tree.register_subscription('only')
tree[17] = b'second'
tree.checkpoint()
tree[17] = b'third'
os._exit(0)   # committed but never answered, no clean close
""", db_path)
    state = pull_named(db_path, 'only')
    positions = [r['position'] for r in state['records']]
    contents = [r['changes'][0]['content_len'] for r in state['records']]
    assert positions == [2, 3]
    assert contents == [len(b'second'), len(b'third')]
    assert tree_get(db_path, 17) == b'third'


def pull_named(path, name):
    code = CHILD_PRELUDE + """
import json
tree = BPlusTree(path, order=8, value_size=16)
sub = tree.open_subscription(%r)
recs = sub.pull(1000)
print(json.dumps({'records': [
    {'position': r.position,
     'changes': [{'sample': c.sample, 'barcode': c.barcode,
                  'content_len': len(c.content)} for c in r.changes]}
    for r in recs]}))
tree.close()
""" % name
    import json
    rv = subprocess.run([sys.executable, '-I', '-c', code, path],
                        check=True, cwd='/', stdout=subprocess.PIPE)
    return json.loads(rv.stdout.decode().strip())


def test_database_keeps_working_after_recovery(db_path):
    create_subscribed_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
archive = tree.open_subscription('archive')
# New commits, a merge and an acknowledgement all keep working
tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
tree.checkpoint()
for rec in archive.pull(1000):
    archive.acknowledge(rec.position)
assert archive.pull(1000) == []
tree.close()
""", db_path)
    state = pull_state(db_path)
    assert state['archive']['remaining'] == []
    assert state['archive']['position'] > 0
