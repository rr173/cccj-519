"""Crash and restart-recovery tests for named drafts.

Child processes simulate abnormal exits (os._exit) at carefully chosen
points and corrupt the last WAL/segment bytes, exactly like
``test_registry_crash.py``. A fresh process then reopens the library by name
and checks that confirmed draft edits, online updates and publish results
survive together, that incomplete records stay invisible, and that an
unpublished draft remains editable while a published one returns its
original result.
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
from bplustree import BPlusTree, BatchError, DraftError, DraftConflictError

path = sys.argv[1]
""".format(repo_root=REPO_ROOT)


def run_child(code, path, check=True):
    full_code = CHILD_PRELUDE + code
    return subprocess.run(
        [sys.executable, '-I', '-c', full_code, path],
        check=check, timeout=180, cwd='/',
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )


def run_reader(code, path):
    rv = run_child(code, path)
    return rv.stdout.decode().strip()


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / 'crash-drafts.db')


SETUP_DB = """
tree = BPlusTree(path, order=8, value_size=16)
tree.insert(17, b'content-of-17')
tree.insert(29, b'content-of-29')
tree.insert(31, b'content-of-31')
tree.submit_batch([
    {'sample': 17, 'barcode': 'A014'},
    {'sample': 29, 'barcode': 'B220'},
])
tree.checkpoint()
tree.close()
"""


def setup_db(path):
    run_child(SETUP_DB, path)


def read_draft(path, name):
    """Reopen the library and dump the draft's key state."""
    code = CHILD_PRELUDE + f"""
tree = BPlusTree(path, order=8, value_size=16)
d = tree.open_draft({name!r})
out = [d.state]
out.append(repr(d.get(17)))
out.append(repr(d.barcode_of(17)))
out.append(repr(d.scan('A014')))
out.append(repr(d.get(29)))
res = d.publish() if d.state == 'editing' else d.publish_result
out.append(repr(res))
tree.close()
print('|'.join(out))
"""
    rv = subprocess.run([sys.executable, '-I', '-c', code, path],
                        check=True, timeout=180, cwd='/',
                        stdout=subprocess.PIPE)
    return rv.stdout.decode().strip().split('|')


def test_draft_edit_survives_kill_without_close(db_path):
    """A confirmed draft batch committed to its delta WAL survives kill."""
    setup_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
d = tree.create_draft('qa')
d.submit_batch([
    {'sample': 17, 'content': b'draft-17', 'barcode': 'D17'},
])
# Kill without closing: the delta WAL holds the committed batch
os._exit(0)
""", db_path)

    state = read_draft(db_path, 'qa')
    # state, draft get(17), draft barcode_of(17), draft scan A014,
    # draft get(29), publish result (reader publishes the still-editing draft)
    assert state[0] == 'editing'
    assert state[1] == repr(b'draft-17')
    assert state[2] == repr('D17')
    # The baseline barcode A014 is shadowed by the draft rebind
    assert state[3] == 'None'
    assert state[4] == repr(b'content-of-29')
    assert 'samples=[17]' in state[5]

    # The reader's publish merged the draft; a third process sees it online
    verify = run_reader(CHILD_PRELUDE + """
tree = BPlusTree(path, order=8, value_size=16)
assert tree.get(17) == b'draft-17'
assert tree.scan('D17') == (17, b'draft-17')
assert tree.scan('A014') is None
assert tree.scan('B220') == (29, b'content-of-29')
d = tree.open_draft('qa')
assert d.publish().samples == (17,)
tree.close()
print('VERIFY-OK')
""", db_path)
    assert 'VERIFY-OK' in verify


def test_partial_delta_wal_frame_is_discarded(db_path):
    """Garbage in the delta WAL tail must not hide confirmed edits."""
    setup_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
d = tree.create_draft('qa')
d.submit_batch([{'sample': 17, 'content': b'confirmed-17'}])
delta_wal = os.path.join(path + '.drafts', 'delta-qa.db-wal')
with open(delta_wal, 'ab') as f:
    f.write(b'\\x01\\x02\\x03')  # partial frame header
os._exit(0)
""", db_path)

    code = CHILD_PRELUDE + """
tree = BPlusTree(path, order=8, value_size=16)
d = tree.open_draft('qa')
assert d.get(17) == b'confirmed-17', d.get(17)
# Editing still works after recovery
d.submit_batch([{'sample': 29, 'content': b'confirmed-29'}])
res = d.publish()
assert res.samples == (17, 29), res
assert tree.get(17) == b'confirmed-17'
assert tree.get(29) == b'confirmed-29'
tree.close()
print('RECOVER-OK')
"""
    assert 'RECOVER-OK' in run_reader(code, db_path)


def test_torn_delta_data_page_is_repaired_by_delta_wal(db_path):
    """A partially written delta tree page is replayed from the delta WAL."""
    setup_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
d = tree.create_draft('qa')
big = bytes((i * 13 + 5) % 256 for i in range(60000))
d.submit_batch([{'sample': 17, 'content': big}])
# Simulate a crash mid-merge of the DELTA database: every committed delta
# page has only its first 137 bytes written, while the delta WAL is intact
delta = d._delta
wal = delta._mem._wal
fd = delta._mem._fd
for page in wal.committed_page_numbers():
    data = wal.read_committed_page(page)
    fd.seek(page * delta._tree_conf.page_size)
    fd.write(data[:137])
os._exit(0)
""", db_path)

    code = CHILD_PRELUDE + """
tree = BPlusTree(path, order=8, value_size=16)
d = tree.open_draft('qa')
big = bytes((i * 13 + 5) % 256 for i in range(60000))
assert d.get(17) == big, 'large draft content recovered byte-for-byte'
assert d.scan('A014') == (17, big)
res = d.publish()
assert res.samples == (17,)
assert tree.get(17) == big
tree.close()
print('TORN-OK')
"""
    assert 'TORN-OK' in run_reader(code, db_path)


def test_publish_result_survives_kill_and_is_idempotent(db_path):
    """A fully committed publish answered by the child, then kill -9 style
    exit without close: reopening returns the original result and the merge
    is online."""
    setup_db(db_path)
    original = run_reader(CHILD_PRELUDE + """
import json
tree = BPlusTree(path, order=8, value_size=16)
d = tree.create_draft('qa')
d.submit_batch([
    {'sample': 17, 'content': b'published-17', 'barcode': 'P17'},
    {'sample': 29, 'content': b'published-29'},
])
res = d.publish()
print(json.dumps(res.as_dict()))
sys.stdout.flush()
os._exit(0)
""", db_path)
    import json
    original_result = json.loads(original.strip().splitlines()[-1])
    assert original_result['samples'] == [17, 29]

    code = CHILD_PRELUDE + """
import json
tree = BPlusTree(path, order=8, value_size=16)
d = tree.open_draft('qa')
assert d.is_published
res = d.publish()
assert res.as_dict() == __ORIG__, (res.as_dict(), __ORIG__)
# The merged state is present and a later online update is preserved
assert tree.get(17) == b'published-17'
assert tree.scan('P17') == (17, b'published-17')
assert tree.get(29) == b'published-29'
tree.submit_batch([{'sample': 31, 'content': b'later-online'}])
assert d.publish().as_dict() == __ORIG__
assert tree.get(31) == b'later-online'
tree.close()
print('IDEMPOTENT-OK')
""".replace('__ORIG__', repr(original_result))
    assert 'IDEMPOTENT-OK' in run_reader(code, db_path)


def test_partial_online_wal_keeps_unpublished_draft_editable(db_path):
    """A torn online WAL tail (simulating an interrupted publish) is ignored;
    the draft's confirmed edits remain and the publish can then succeed."""
    setup_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
d = tree.create_draft('qa')
d.submit_batch([{'sample': 17, 'content': b'draft-17'}])
# Garbage tail on the online WAL, as if a publish record was half-written
with open(path + '-wal', 'ab') as f:
    f.write(b'\\x01\\x04\\x00\\x00\\x00')
os._exit(0)
""", db_path)

    code = CHILD_PRELUDE + """
tree = BPlusTree(path, order=8, value_size=16)
# Online state never saw the draft change
assert tree.get(17) == b'content-of-17'
assert tree.scan('A014') == (17, b'content-of-17')
d = tree.open_draft('qa')
assert d.state == 'editing'
assert d.get(17) == b'draft-17'
res = d.publish()
assert res.samples == (17,)
assert tree.get(17) == b'draft-17'
tree.close()
print('PARTIAL-OK')
"""
    assert 'PARTIAL-OK' in run_reader(code, db_path)


def test_pin_segment_isolation_across_restart_and_merge(db_path):
    """With a pin segment produced by a merge while both draft and online
    changes existed, a reopened draft still reads its creation baseline plus
    its own edits, while the online library keeps the later change."""
    setup_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
d = tree.create_draft('qa')
d.submit_batch([{'sample': 17, 'content': b'draft-17', 'barcode': 'Q17'}])
# A disjoint online correction lands and is merged while the draft pins
tree.submit_batch([{'sample': 29, 'content': b'online-29'}])
tree.checkpoint()
# In-process isolation holds after the merge
assert d.get(17) == b'draft-17'
assert d.get(29) == b'content-of-29'
assert tree.get(29) == b'online-29'
os._exit(0)
""", db_path)

    code = CHILD_PRELUDE + """
tree = BPlusTree(path, order=8, value_size=16)
d = tree.open_draft('qa')
# After restart the persistent pin still freezes the creation state
assert d.get(17) == b'draft-17', d.get(17)
assert d.scan('Q17') == (17, b'draft-17')
assert d.get(29) == b'content-of-29', d.get(29)
assert d.scan('B220') == (29, b'content-of-29')
# Online kept its own later change
assert tree.get(29) == b'online-29'
assert tree.scan('B220') == (29, b'online-29')
# Publishing the draft only touches sample 17; the online 29 change stays
res = d.publish()
assert res.samples == (17,), res
assert tree.get(17) == b'draft-17'
assert tree.scan('Q17') == (17, b'draft-17')
assert tree.get(29) == b'online-29'
tree.close()
print('PIN-OK')
"""
    assert 'PIN-OK' in run_reader(code, db_path)


def test_torn_online_pages_with_draft_recovers_all(db_path):
    """Torn tree pages during a merge while a draft exists: the online WAL
    replay restores the confirmed online update, the draft delta restores
    its edit, and the draft can still publish."""
    setup_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
d = tree.create_draft('qa')
d.submit_batch([{'sample': 17, 'content': b'draft-17'}])
# Confirmed online update still only in the online WAL (no checkpoint)
tree.submit_batch([{'sample': 29, 'content': b'online-29'}])
# Corrupt every committed online tree page (partial write simulation); the
# intact online WAL remains for replay
wal = tree._mem._wal
fd = tree._mem._fd
for page in wal.committed_page_numbers():
    data = wal.read_committed_page(page)
    fd.seek(page * tree._tree_conf.page_size)
    fd.write(data[:137])
os._exit(0)
""", db_path)

    code = CHILD_PRELUDE + """
tree = BPlusTree(path, order=8, value_size=16)
# Online update recovered together with the rest of the committed WAL
assert tree.get(29) == b'online-29', tree.get(29)
assert tree.scan('B220') == (29, b'online-29')
# Draft edit recovered from its own delta WAL
d = tree.open_draft('qa')
assert d.state == 'editing'
assert d.get(17) == b'draft-17', d.get(17)
# Sample 17 was never online-changed, so the draft publish is accepted
res = d.publish()
assert res.samples == (17,), res
assert tree.get(17) == b'draft-17'
assert tree.get(29) == b'online-29'
tree.close()
print('TORN-ONLINE-OK')
"""
    assert 'TORN-ONLINE-OK' in run_reader(code, db_path)


def test_stale_publish_after_online_change_is_rejected_after_restart(db_path):
    """The version history is durable: an online change after draft creation
    (and a restart in between) still blocks the draft publish."""
    setup_db(db_path)
    run_child("""
tree = BPlusTree(path, order=8, value_size=16)
d = tree.create_draft('qa')
d.submit_batch([{'sample': 17, 'content': b'draft-17'}])
tree.submit_batch([{'sample': 17, 'content': b'online-17'}])
tree.close()
""", db_path)

    code = CHILD_PRELUDE + """
tree = BPlusTree(path, order=8, value_size=16)
d = tree.open_draft('qa')
assert d.get(17) == b'draft-17'
try:
    d.publish()
except DraftConflictError:
    print('STALE-REJECTED')
else:
    raise AssertionError('publish should have been rejected')
# Draft remains editable
d.submit_batch([{'sample': 31, 'content': b'draft-31'}])
try:
    d.publish()
except DraftConflictError:
    print('STILL-REJECTED')
tree.close()
"""
    out = run_reader(code, db_path)
    assert 'STALE-REJECTED' in out
    assert 'STILL-REJECTED' in out
