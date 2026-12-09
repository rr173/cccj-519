"""Tests for reopenable named quality-check drafts.

These cover the draft API semantics from the lab task: unique named drafts
starting at the committed creation state, repeated content/barcode edits
with the existing batch rules (including swaps), layered by-number and scan
reads, isolation from the online library and other drafts, restart
reopening, publish diffing, the online-change staleness rule (including
reverted changes), barcode contention with non-participating samples,
atomic failure, idempotent publish, open snapshots across publish and
checkpoint, large overflow contents and iteration.

Crash/restart subprocess scenarios live in ``test_drafts_crash.py`` and the
8192-sample / 32 MiB disk-budget scenario in ``scripts/verify_drafts.py``.
"""
import threading

import pytest

from bplustree import (
    BPlusTree, BatchError, DraftError, DraftNotFound, DraftConflictError,
    DraftPublishResult,
)


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / 'drafts.db')


@pytest.fixture
def tree(db_path):
    t = BPlusTree(db_path, order=8, value_size=16, cache_size=64)
    for i in range(6):
        t.insert(i, ('content-{}'.format(i)).encode())
    t.submit_batch([
        {'sample': i, 'barcode': 'BC{:03d}'.format(i)} for i in range(6)
    ])
    t.checkpoint()
    yield t
    t.close()


def reopen(db_path):
    """Open the same database in a fresh in-process handle."""
    return BPlusTree(db_path, order=8, value_size=16, cache_size=64)


# #####################################################################
# Naming and lifecycle
# #####################################################################

def test_create_draft_unique_names_and_validation(tree):
    d = tree.create_draft('qa-night-1')
    assert d.name == 'qa-night-1'
    assert d.state == 'editing'
    assert d.is_published is False
    assert tree.list_draft_names() == ['qa-night-1']
    assert tree.draft_exists('qa-night-1') is True

    with pytest.raises(DraftError):
        tree.create_draft('qa-night-1')

    for bad in ('', 'a' * 65, 'bad name', 'a/b', 'a\\b', '.', '..',
                '-leading', '_leading', 17, None):
        with pytest.raises(DraftError):
            tree.create_draft(bad)

    with pytest.raises(DraftNotFound):
        tree.open_draft('does-not-exist')
    assert tree.list_draft_names() == ['qa-night-1']


def test_open_draft_returns_same_handle(tree):
    d1 = tree.create_draft('qa')
    d2 = tree.open_draft('qa')
    assert d1 is d2


# #####################################################################
# Creation baseline and isolation
# #####################################################################

def test_draft_frozen_at_creation_state(tree):
    d = tree.create_draft('qa')
    # Online moves after creation do not reach the draft
    tree.submit_batch([{'sample': 0, 'content': b'online-after'}])
    tree.submit_batch([{'sample': 1, 'barcode': 'CHANGED'}])
    tree.checkpoint()

    assert d.get(0) == b'content-0'
    assert d.get(1) == b'content-1'
    assert d.barcode_of(1) == 'BC001'
    assert d.scan('BC000') == (0, b'content-0')
    assert d.scan('BC001') == (1, b'content-1')
    assert d.scan('CHANGED') is None
    # The online library itself sees the new state
    assert tree.get(0) == b'online-after'
    assert tree.scan('CHANGED') == (1, b'content-1')


def test_draft_edit_does_not_touch_online(tree):
    d = tree.create_draft('qa')
    d.submit_batch([
        {'sample': 0, 'content': b'draft-0', 'barcode': 'D000'},
        {'sample': 1, 'barcode': 'D001'},
    ])
    assert tree.get(0) == b'content-0'
    assert tree.barcode_of(0) == 'BC000'
    assert tree.barcode_of(1) == 'BC001'
    assert tree.scan('D000') is None
    assert tree.scan('D001') is None


def test_two_drafts_are_independent(tree):
    d1 = tree.create_draft('alpha')
    d1.submit_batch([{'sample': 0, 'content': b'alpha-0'}])

    # An online change and a second draft created afterwards both coexist
    tree.submit_batch([{'sample': 2, 'content': b'online-2'}])
    d2 = tree.create_draft('beta')
    d2.submit_batch([{'sample': 1, 'content': b'beta-1'}])

    # d1 keeps its own edit and its creation baseline (sample 2 still old)
    assert d1.get(0) == b'alpha-0'
    assert d1.get(1) == b'content-1'
    assert d1.get(2) == b'content-2'
    assert d1.scan('BC002') == (2, b'content-2')

    # d2 started after the online change, so it sees it, plus its own edit
    assert d2.get(0) == b'content-0'
    assert d2.get(1) == b'beta-1'
    assert d2.get(2) == b'online-2'

    # Neither draft leaks into the online library or the other draft
    assert tree.get(0) == b'content-0'
    assert tree.get(1) == b'content-1'
    assert tree.get(2) == b'online-2'
    assert d1.get(1) == b'content-1'
    assert d2.get(0) == b'content-0'


# #####################################################################
# Draft batch rules and layered barcode semantics
# #####################################################################

def test_draft_content_and_barcode_scan(tree):
    d = tree.create_draft('qa')
    d.submit_batch([{'sample': 0, 'content': b'draft-0', 'barcode': 'D000'}])
    assert d.get(0) == b'draft-0'
    assert d.barcode_of(0) == 'D000'
    assert d.scan('D000') == (0, b'draft-0')
    # The old baseline barcode is shadowed by the draft unbind/rebind overlay
    assert d.scan('BC000') is None
    # Other baseline bindings are untouched
    assert d.scan('BC001') == (1, b'content-1')


def test_draft_swap_two_baseline_barcodes(tree):
    d = tree.create_draft('qa')
    d.submit_batch([
        {'sample': 0, 'barcode': 'BC001'},
        {'sample': 1, 'barcode': 'BC000'},
    ])
    assert d.scan('BC000') == (1, b'content-1')
    assert d.scan('BC001') == (0, b'content-0')
    assert d.barcode_of(0) == 'BC001'
    assert d.barcode_of(1) == 'BC000'
    # Online is unaffected
    assert tree.scan('BC000') == (0, b'content-0')
    assert tree.scan('BC001') == (1, b'content-1')


def test_draft_multi_step_overlay_lifecycle(tree):
    d = tree.create_draft('qa')
    # Swap A/B between samples 0 and 1
    d.submit_batch([
        {'sample': 0, 'barcode': 'BC001'},
        {'sample': 1, 'barcode': 'BC000'},
    ])
    assert d.scan('BC000') == (1, b'content-1')
    assert d.scan('BC001') == (0, b'content-0')

    # Unbind the barcode now on sample 1
    d.submit_batch([{'sample': 1, 'barcode': None}])
    assert d.barcode_of(1) is None
    assert d.scan('BC000') is None
    assert d.scan('BC001') == (0, b'content-0')

    # Rebind the released barcode to sample 2 (baseline owner of BC002)
    # -> use a fresh barcode instead for the transfer test below
    d.submit_batch([{'sample': 2, 'barcode': 'BC000'}])
    assert d.scan('BC000') == (2, b'content-2')
    assert d.barcode_of(2) == 'BC000'
    # BC002 (baseline on 2) was released by this rebind
    assert d.scan('BC002') is None

    # Transfer BC000 from 2 to 0 within one batch while 0 gives BC001
    d.submit_batch([
        {'sample': 0, 'barcode': 'BC000'},
        {'sample': 2, 'barcode': 'BC001'},
    ])
    assert d.scan('BC000') == (0, b'content-0')
    assert d.scan('BC001') == (2, b'content-2')
    assert d.barcode_of(0) == 'BC000'
    assert d.barcode_of(2) == 'BC001'
    assert d.barcode_of(1) is None


def test_draft_batch_rejects_unknown_and_bad_shapes(tree):
    d = tree.create_draft('qa')
    with pytest.raises(BatchError):
        d.submit_batch([{'sample': 999, 'content': b'x'}])
    with pytest.raises(BatchError):
        d.submit_batch([
            {'sample': 0, 'barcode': 'A'},
            {'sample': 0, 'barcode': 'B'},
        ])
    for bad in (
        [{'sample': '0', 'barcode': 'A'}],
        [{'sample': True}],
        [{'sample': -1}],
        [{'sample': 0, 'barcode': ''}],
        [{'sample': 0, 'barcode': 'x' * 65}],
        [{'sample': 0, 'barcode': 5}],
        [{'sample': 0, 'content': 'not-bytes'}],
        [{'sample': 0, 'bogus': 1}],
        ['not-a-mapping'],
    ):
        with pytest.raises(BatchError):
            d.submit_batch(bad)
    # Nothing was applied
    assert d.get(0) == b'content-0'
    assert d.barcode_of(0) == 'BC000'


def test_draft_batch_rejects_baseline_conflict_without_giveup(tree):
    d = tree.create_draft('qa')
    # BC000 is owned at creation by sample 0, which is absent from the batch
    with pytest.raises(BatchError):
        d.submit_batch([{'sample': 2, 'barcode': 'BC000'}])
    assert d.scan('BC000') == (0, b'content-0')
    assert d.barcode_of(2) == 'BC002'


def test_draft_batch_rejects_intra_batch_conflict(tree):
    d = tree.create_draft('qa')
    with pytest.raises(BatchError):
        d.submit_batch([
            {'sample': 0, 'barcode': 'SHARED'},
            {'sample': 1, 'barcode': 'SHARED'},
        ])
    assert d.scan('SHARED') is None


def test_draft_failed_batch_is_atomic(tree):
    d = tree.create_draft('qa')
    d.submit_batch([{'sample': 0, 'content': b'good-0', 'barcode': 'G0'}])
    with pytest.raises(BatchError):
        d.submit_batch([
            {'sample': 0, 'content': b'should-not-stick'},
            {'sample': 1, 'barcode': 'G0'},  # G0 owned by 0, not giving up
        ])
    assert d.get(0) == b'good-0'
    assert d.scan('G0') == (0, b'good-0')
    assert d.barcode_of(1) == 'BC001'


def test_draft_empty_and_noop_batches(tree):
    d = tree.create_draft('qa')
    d.submit_batch([])
    d.submit_batch([{'sample': 0}])
    d.submit_batch([{'sample': 0, 'barcode': 'BC000'}])
    assert d.barcode_of(0) == 'BC000'


# #####################################################################
# Reopening
# #####################################################################

def test_reopen_unpublished_draft_and_continue(tree, db_path):
    d = tree.create_draft('qa')
    d.submit_batch([{'sample': 0, 'content': b'first'}])
    tree.close()

    t2 = reopen(db_path)
    try:
        d2 = t2.open_draft('qa')
        assert d2.state == 'editing'
        assert d2.get(0) == b'first'
        # Baseline still frozen at creation despite the setup checkpoint
        assert d2.get(1) == b'content-1'
        d2.submit_batch([{'sample': 1, 'content': b'second'}])
        assert d2.get(1) == b'second'
        res = d2.publish()
        assert res.samples == (0, 1)
        assert t2.get(0) == b'first'
        assert t2.get(1) == b'second'
    finally:
        t2.close()


def test_draft_persists_large_overflow_content(tree, db_path):
    big = bytes((i * 37 + 11) % 256 for i in range(100_000))
    d = tree.create_draft('big')
    d.submit_batch([{'sample': 2, 'content': big}])
    assert d.get(2) == big
    assert d.scan('BC002') == (2, big)
    tree.close()

    t2 = reopen(db_path)
    try:
        d2 = t2.open_draft('big')
        assert d2.get(2) == big
        assert d2.scan('BC002') == (2, big)
        res = d2.publish()
        assert res.samples == (2,)
        assert t2.get(2) == big
        assert t2.scan('BC002') == (2, big)
    finally:
        t2.close()


def test_draft_iteration_overlays(tree):
    d = tree.create_draft('qa')
    d.submit_batch([{'sample': 0, 'content': b'iter-0'}])
    d.submit_batch([{'sample': 3, 'barcode': 'ZZZ'}])

    assert list(d.keys()) == list(range(6))
    items = dict(d.items())
    assert items[0] == b'iter-0'
    assert items[1] == b'content-1'
    assert list(d.keys(slice(1, 4))) == [1, 2, 3]
    assert dict(d.items(slice(1, 3))) == {1: b'content-1', 2: b'content-2'}
    assert d.barcode_of(3) == 'ZZZ'
    assert d.scan('ZZZ') == (3, b'content-3')
    # The baseline barcode of sample 3 is shadowed
    assert d.scan('BC003') is None


# #####################################################################
# Publish semantics
# #####################################################################

def test_publish_applies_only_differing_samples(tree):
    d = tree.create_draft('qa')
    d.submit_batch([{'sample': 0, 'content': b'pub-0'}])
    d.submit_batch([{'sample': 1, 'barcode': 'NEW1'}])
    # Sample 2 is never touched

    res = d.publish()
    assert isinstance(res, DraftPublishResult)
    assert res.name == 'qa'
    assert res.samples == (0, 1)
    assert res.publish_seq >= 1
    assert res.as_dict()['samples'] == [0, 1]

    # The correction is live online
    assert tree.get(0) == b'pub-0'
    assert tree.barcode_of(0) == 'BC000'  # content-only keeps barcode
    assert tree.barcode_of(1) == 'NEW1'
    assert tree.scan('NEW1') == (1, b'content-1')
    assert tree.scan('BC001') is None
    # Untouched samples keep everything
    assert tree.get(2) == b'content-2'
    assert tree.barcode_of(2) == 'BC002'
    assert tree.scan('BC002') == (2, b'content-2')
    assert tree.get(5) == b'content-5'

    # Draft is locked and publish is idempotent in-process
    assert d.is_published
    with pytest.raises(DraftError):
        d.submit_batch([{'sample': 0, 'content': b'later'}])
    assert d.publish() == res
    assert d.publish_result == res

    # Online updates after publish are preserved and do not change the result
    tree.submit_batch([{'sample': 4, 'content': b'after-publish'}])
    assert d.publish() == res
    assert tree.get(4) == b'after-publish'


def test_publish_empty_draft_succeeds_and_locks(tree):
    d = tree.create_draft('empty')
    res = d.publish()
    assert res.samples == ()
    assert d.is_published
    assert d.publish() == res
    with pytest.raises(DraftError):
        d.submit_batch([])


def test_publish_idempotent_after_restart(tree, db_path):
    d = tree.create_draft('qa')
    d.submit_batch([
        {'sample': 0, 'content': b'restart-0', 'barcode': 'R0'},
        {'sample': 1, 'barcode': 'R1'},
    ])
    res = d.publish()
    tree.close()

    t2 = reopen(db_path)
    try:
        d2 = t2.open_draft('qa')
        assert d2.is_published
        r2 = d2.publish()
        assert r2 == res
        # The merge is on disk
        assert t2.get(0) == b'restart-0'
        assert t2.scan('R0') == (0, b'restart-0')
        assert t2.scan('R1') == (1, b'content-1')
        # A later online update survives the repeated publish
        t2.submit_batch([{'sample': 2, 'content': b'post-restart'}])
        assert d2.publish() == res
        assert t2.get(2) == b'post-restart'
    finally:
        t2.close()


def test_publish_rejects_sample_changed_online_content_even_reverted(tree):
    d = tree.create_draft('qa')
    d.submit_batch([{'sample': 0, 'content': b'draft-0'}])

    # Online changes sample 0, then restores the exact creation bytes
    tree.submit_batch([{'sample': 0, 'content': b'online-temp'}])
    tree.submit_batch([{'sample': 0, 'content': b'content-0'}])

    with pytest.raises(DraftConflictError):
        d.publish()
    # Online and draft are both unchanged by the failed publish
    assert tree.get(0) == b'content-0'
    assert d.get(0) == b'draft-0'
    assert d.state == 'editing'
    # The draft can still be edited and, after dropping the stale sample,
    # a different correction can publish
    d.submit_batch([{'sample': 2, 'content': b'fresh-2'}])
    with pytest.raises(DraftConflictError):
        d.publish()  # sample 0 is still in the plan and still stale


def test_publish_rejects_barcode_changed_online_even_reverted(tree):
    d = tree.create_draft('qa')
    d.submit_batch([{'sample': 0, 'content': b'draft-0'}])

    tree.submit_batch([{'sample': 0, 'barcode': 'TMP'}])
    tree.submit_batch([{'sample': 0, 'barcode': 'BC000'}])  # restore

    with pytest.raises(DraftConflictError):
        d.publish()
    assert tree.barcode_of(0) == 'BC000'
    assert d.state == 'editing'


def test_publish_rejects_barcode_contention_with_nonparticipating_sample(tree):
    d = tree.create_draft('qa')
    # At creation 'FREE-X' is unregistered, so the draft may take it
    d.submit_batch([{'sample': 0, 'barcode': 'FREE-X'}])

    # After creation an online sample outside the draft grabs the same code
    tree.submit_batch([{'sample': 3, 'barcode': 'FREE-X'}])

    with pytest.raises(DraftConflictError):
        d.publish()
    # Nothing merged: the online registration stands, the draft stays open
    assert tree.scan('FREE-X') == (3, b'content-3')
    assert tree.barcode_of(0) == 'BC000'
    assert d.state == 'editing'
    assert d.scan('FREE-X') == (0, b'content-0')

    # Adjust the draft to a free barcode and retry: succeeds, preserves the
    # unrelated online contention winner
    d.submit_batch([{'sample': 0, 'barcode': 'OTHER-FREE'}])
    res = d.publish()
    assert res.samples == (0,)
    assert tree.scan('OTHER-FREE') == (0, b'content-0')
    assert tree.scan('FREE-X') == (3, b'content-3')
    assert tree.barcode_of(3) == 'FREE-X'
    assert tree.scan('BC000') is None  # sample 0 gave its baseline code


def test_failed_publish_is_atomic(tree):
    d = tree.create_draft('qa')
    d.submit_batch([
        {'sample': 0, 'content': b'd0'},
        {'sample': 1, 'content': b'd1'},
    ])
    # Make sample 1 stale online
    tree.submit_batch([{'sample': 1, 'content': b'o1'}])
    before = {i: tree.get(i) for i in range(6)}
    with pytest.raises(DraftConflictError):
        d.publish()
    after = {i: tree.get(i) for i in range(6)}
    assert before == after
    # No publish record was written
    assert tree.get_draft_publish_seq('qa') is None


def test_publish_with_open_snapshots_and_checkpoint(tree):
    d = tree.create_draft('qa')
    d.submit_batch([
        {'sample': 0, 'content': b'pub-0'},
        {'sample': 1, 'barcode': 'P1'},
    ])

    before = tree.snapshot()
    res = d.publish()
    after = tree.snapshot()

    # More normal writes and a WAL merge while both read transactions live
    tree.submit_batch([{'sample': 4, 'content': b'extra-4'}])
    tree.checkpoint()

    # The pre-publish transaction keeps the creation-era views
    assert before.get(0) == b'content-0'
    assert before.get(1) == b'content-1'
    assert before.scan('BC001') == (1, b'content-1')
    assert before.get(4) == b'content-4'
    # The post-publish transaction sees the merge
    assert after.get(0) == b'pub-0'
    assert after.scan('P1') == (1, b'content-1')
    assert after.scan('BC001') is None
    assert after.get(4) == b'content-4'  # opened before the extra write
    # Current library sees everything
    assert tree.get(0) == b'pub-0'
    assert tree.get(4) == b'extra-4'
    assert res.samples == (0, 1)
    before.close()
    after.close()


def test_draft_view_survives_repeated_checkpoints_without_restart(tree):
    d = tree.create_draft('qa')
    d.submit_batch([{'sample': 0, 'content': b'draft-0'}])
    for round_ in range(3):
        tree.submit_batch([
            {'sample': i,
             'content': 'online-r{}-{}'.format(round_, i).encode()}
            for i in range(1, 6)
        ])
        tree.checkpoint()
    assert d.get(0) == b'draft-0'
    assert d.get(1) == b'content-1'
    assert d.scan('BC004') == (4, b'content-4')
    # The pin segments accumulated and remain registered
    assert len(tree._mem._segments) >= 3


# #####################################################################
# Concurrency
# #####################################################################

def test_concurrent_disjoint_drafts_publish(tree):
    da = tree.create_draft('A')
    db = tree.create_draft('B')
    errors = []

    def worker(draft, samples, tag):
        try:
            ops = [
                {'sample': s, 'content': ('%s-%d' % (tag, s)).encode()}
                for s in samples
            ]
            draft.submit_batch(ops)
            draft.publish()
        except Exception as exc:  # pragma: no cover - reported below
            errors.append(exc)

    threads = [
        threading.Thread(target=worker, args=(da, [0, 1], 'A')),
        threading.Thread(target=worker, args=(db, [2, 3], 'B')),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert tree.get(0) == b'A-0'
    assert tree.get(1) == b'A-1'
    assert tree.get(2) == b'B-2'
    assert tree.get(3) == b'B-3'
    assert da.publish().samples == (0, 1)
    assert db.publish().samples == (2, 3)


def test_concurrent_same_draft_submits_serialize(tree):
    d = tree.create_draft('qa')
    barrier = threading.Barrier(4)
    errors = []

    def edit(i):
        barrier.wait()
        try:
            d.submit_batch([{'sample': 0, 'content': ('v%d' % i).encode()}])
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=edit, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    # All batches committed one after another; the final value is one of the
    # four and the draft remains coherent and publishable
    assert d.get(0) in [b'v0', b'v1', b'v2', b'v3']
    res = d.publish()
    assert res.samples == (0,)
