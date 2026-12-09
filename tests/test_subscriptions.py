"""Functional tests for named commit-stream subscriptions."""
import pytest

from bplustree import (
    BPlusTree, BatchError, CommitRecord, SampleChange, SubscriptionError,
)


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / 'sub.db')


@pytest.fixture
def tree(db_path):
    t = BPlusTree(db_path, order=8, value_size=16)
    yield t
    t.close()


@pytest.fixture
def lab(tree):
    """The lab library: sample 17 with a body, plus two subscribers."""
    tree.insert(17, b'A' * 20)
    tree.insert(29, b'body-29' * 3)
    report = tree.register_subscription('report')
    archive = tree.register_subscription('archive')
    return tree, report, archive


# ########################### registration #################################

def test_subscription_starts_after_existing_commits(tree):
    tree.insert(17, b'before')
    sub = tree.register_subscription('report')
    assert sub.pull() == []
    tree[17] = b'after'
    recs = sub.pull()
    assert len(recs) == 1
    assert recs[0].changes[0].content == b'after'


def test_duplicate_registration_rejected_and_open_resumes(tree):
    tree.register_subscription('report')
    with pytest.raises(SubscriptionError):
        tree.register_subscription('report')
    with pytest.raises(SubscriptionError):
        tree.open_subscription('ghost')
    # Reopening an existing name just hands back the same progress
    handle = tree.open_subscription('report')
    assert handle.name == 'report' and handle.position == 0


def test_subscription_name_validation(tree):
    for bad in ('', 'a' * 65, 'bad/name', '_lead', '-lead', 'sp ace', 7):
        with pytest.raises(SubscriptionError):
            tree.register_subscription(bad)
    for good in ('report', 'arch-ive_1.2', 'A', '9'):
        tree.register_subscription(good)
    assert tree.list_subscription_names() == ['9', 'A', 'arch-ive_1.2',
                                              'report']
    assert tree.subscription_exists('report')
    assert not tree.subscription_exists('nope')


def test_progress_persists_across_reopen(db_path, lab):
    tree, report, archive = lab
    tree[17] = b'B' * 20
    tree[17] = b'C' * 20
    recs = report.pull(100)
    # The fixture's two inserts occupy positions 1 and 2, before subscribers
    assert [r.position for r in recs] == [3, 4]
    report.acknowledge(3)
    tree.close()

    reopened = BPlusTree(db_path, order=8, value_size=16)
    report2 = reopened.open_subscription('report')
    archive2 = reopened.open_subscription('archive')
    assert report2.position == 3
    assert [r.position for r in report2.pull(100)] == [4]
    # The other subscriber kept its own progress
    assert archive2.position == 0
    assert [r.position for r in archive2.pull(100)] == [3, 4]
    reopened.close()


# ############################# pull / ack #################################

def test_pull_does_not_advance_and_respects_limit(lab):
    tree, report, _ = lab
    for i in range(5):
        tree[17] = ('v%d' % i).encode() * 7
    # Fixture inserts ended at position 2; the five overwrites are 3..7
    assert [r.position for r in report.pull(2)] == [3, 4]
    # Same records come back: pulling never moves the position
    assert [r.position for r in report.pull(2)] == [3, 4]
    assert report.position == 0
    with pytest.raises(ValueError):
        report.pull(0)
    with pytest.raises(ValueError):
        report.pull(-1)


def test_acknowledge_is_cumulative_and_never_goes_back(lab):
    tree, report, _ = lab
    tree[17] = b'B' * 20
    tree[17] = b'C' * 20
    report.acknowledge(4)
    assert report.position == 4
    # Repeated ack and an older position keep the progress unchanged
    assert report.acknowledge(4) == 4
    assert report.acknowledge(3) == 4
    assert report.position == 4
    assert [r.position for r in report.pull(100)] == []


def test_acknowledging_unpublished_position_fails(lab):
    tree, report, _ = lab
    tree[17] = b'B' * 20
    future = tree._mem._online_seq + 50
    with pytest.raises(SubscriptionError):
        report.acknowledge(future)
    with pytest.raises(SubscriptionError):
        report.acknowledge(0)
    with pytest.raises(ValueError):
        report.acknowledge('2')
    assert report.position == 0


def test_positions_are_dense_and_stable_across_checkpoint(lab):
    tree, report, _ = lab
    positions = []
    for i in range(4):
        tree[17] = ('round-%d' % i).encode() * 4
        positions.append(tree._mem._online_seq)
    assert positions == [3, 4, 5, 6]
    tree.checkpoint()
    pulled = [r.position for r in report.pull(100)]
    assert pulled == positions


# ########################### record contents ##############################

def test_record_carries_post_commit_content_and_explicit_no_barcode(lab):
    tree, report, _ = lab
    tree[17] = b'new body of seventeen'
    rec = report.pull(100)[0]
    assert isinstance(rec, CommitRecord)
    change = rec.changes[0]
    assert isinstance(change, SampleChange)
    assert change.sample == 17
    assert change.content == b'new body of seventeen'
    # Unbound samples must report an explicit None, not a missing field
    assert change.barcode is None
    assert rec.samples == (17,)
    assert rec.as_dict() == {
        'position': rec.position,
        'changes': [{
            'sample': 17,
            'content': b'new body of seventeen',
            'barcode': None,
        }],
    }


def test_record_carries_bound_barcode(lab):
    tree, report, _ = lab
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    change = report.pull(100)[0].changes[0]
    assert change.sample == 17 and change.barcode == 'A014'
    assert change.content == b'A' * 20


def test_barcode_swap_is_one_commit(lab):
    tree, report, _ = lab
    tree.submit_batch([{'sample': 29, 'barcode': 'B220'}])
    report.acknowledge(report.pull(100)[-1].position)
    tree.submit_batch([
        {'sample': 17, 'barcode': 'B220', 'content': b'seventeen-v2'},
        {'sample': 29, 'barcode': 'A014'},
    ])
    recs = report.pull(100)
    assert len(recs) == 1
    rec = recs[0]
    assert rec.samples == (17, 29)
    by_sample = {c.sample: c for c in rec.changes}
    assert by_sample[17].barcode == 'B220'
    assert by_sample[17].content == b'seventeen-v2'
    assert by_sample[29].barcode == 'A014'


def test_unbind_is_delivered_with_none_barcode(lab):
    tree, report, _ = lab
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    tree.submit_batch([{'sample': 17, 'barcode': None}])
    last = report.pull(100)[-1]
    assert last.changes[0].barcode is None


# #################### which operations produce records ####################

def test_noop_and_rejected_operations_produce_no_record(lab):
    tree, report, _ = lab
    tree[17] = b'B' * 20
    seq = tree._mem._online_seq
    # Same content: no effective change
    tree[17] = b'B' * 20
    # A no-op batch
    tree.submit_batch([{'sample': 17}])
    # Rejected batch (unknown sample)
    with pytest.raises(BatchError):
        tree.submit_batch([{'sample': 999, 'barcode': 'X'}])
    # Rejected insert (duplicate key without replace)
    with pytest.raises(ValueError):
        tree.insert(17, b'whatever')
    assert tree._mem._online_seq == seq
    assert len(report.pull(100)) == 1


def test_batch_insert_is_a_single_commit(tree, lab):
    tree, report, _ = lab
    tree.batch_insert((i, ('k%d' % i).encode() * 4) for i in (50, 51, 52))
    recs = report.pull(100)
    assert len(recs) == 1
    assert recs[0].samples == (50, 51, 52)


def test_new_insert_is_delivered_even_without_barcode(tree):
    sub = tree.register_subscription('s')
    tree.insert(7, b'brand new sample')
    rec = sub.pull(100)[0]
    assert rec.samples == (7,)
    assert rec.changes[0].content == b'brand new sample'
    assert rec.changes[0].barcode is None


def test_draft_edits_unpublished_produce_nothing_and_publish_is_streamed(
        tree, lab):
    tree, report, _ = lab
    draft = tree.create_draft('d1')
    draft.submit_batch([{'sample': 17, 'content': b'draft body' * 2}])
    assert report.pull(100) == []
    result = draft.publish()
    seq = tree._mem._online_seq
    recs = report.pull(100)
    assert len(recs) == 1 and recs[0].position == result.publish_seq
    assert recs[0].changes[0].content == b'draft body' * 2
    # Repeated publish returns the same result and creates no new record
    assert draft.publish() == result
    assert tree._mem._online_seq == seq
    assert len(report.pull(100)) == 1


def test_draft_publish_with_empty_diff_creates_no_record(tree, lab):
    tree, report, _ = lab
    draft = tree.create_draft('empty')
    draft.publish()
    assert report.pull(100) == []


# ######################### independent subscribers ########################

def test_subscribers_advance_independently(lab):
    tree, report, archive = lab
    for i in range(6):
        tree[17] = ('body-%d' % i).encode() * 4
    all_recs = report.pull(1000)
    # Report confirms everything; archive stays put
    for rec in all_recs:
        report.acknowledge(rec.position)
    assert report.pull(100) == []
    # The archive still receives the full original stream, even though the
    # same sample was overwritten many times afterwards
    backlog = archive.pull(1000)
    assert [r.position for r in backlog] == [r.position for r in all_recs]
    assert backlog[0].changes[0].content == b'body-0' * 4
    assert backlog[-1].changes[0].content == b'body-5' * 4


def test_garbage_collection_keeps_unconfirmed_payloads(lab):
    tree, report, archive = lab
    for i in range(6):
        tree[17] = ('gc-%d' % i).encode() * 4
    # Report confirms through the end; archive only through the first change
    recs = report.pull(1000)
    for rec in recs:
        report.acknowledge(rec.position)
    archive.acknowledge(recs[1].position)
    # GC must not have reclaimed payloads the archive can still read
    backlog = archive.pull(1000)
    assert [r.position for r in backlog] == [r.position for r in recs[2:]]
    assert backlog[0].changes[0].content == b'gc-2' * 4


# ############################# concurrency ################################

def test_snapshots_keep_their_views_while_stream_advances(lab):
    tree, report, _ = lab
    t1 = tree.snapshot()
    tree[17] = b'after-t1' * 2
    t2 = tree.snapshot()
    tree.submit_batch([
        {'sample': 17, 'barcode': 'A014'},
        {'sample': 29, 'barcode': 'B220'},
    ])
    tree.checkpoint()
    tree[29] = b'after-checkpoint'
    tree.checkpoint()

    # Both read transactions keep their own sample views
    assert t1.get(17) == b'A' * 20
    assert t1.barcode_of(17) is None
    assert t2.get(17) == b'after-t1' * 2
    assert t2.barcode_of(17) is None
    assert tree.get(29) == b'after-checkpoint'
    assert tree.scan('A014') == (17, b'after-t1' * 2)
    # The subscription still saw every post-registration commit in order:
    # one overwrite, one barcode batch and one later overwrite
    positions = [r.position for r in report.pull(100)]
    assert positions == sorted(positions) and len(positions) == 3
    t1.close()
    t2.close()


def test_concurrent_readers_and_writer_threads(lab):
    import threading

    tree, report, archive = lab
    errors = []

    def writer():
        try:
            for i in range(40):
                tree.submit_batch([
                    {'sample': 17, 'content': ('w%03d' % i).encode() * 5}
                ])
        except Exception as exc:  # pragma: no cover - failure reporter
            errors.append(exc)

    def reader():
        try:
            for _ in range(40):
                tree.snapshot().close()
                report.pull(10)
        except Exception as exc:  # pragma: no cover - failure reporter
            errors.append(exc)

    threads = [threading.Thread(target=writer)]
    threads += [threading.Thread(target=reader) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    recs = report.pull(1000)
    assert len(recs) == 40
    for rec in recs:
        report.acknowledge(rec.position)


# ############################# large values ###############################

def test_large_multi_chain_payloads_round_trip(db_path):
    tree = BPlusTree(db_path, page_size=512, order=8, value_size=32)
    sub = tree.register_subscription('s')
    tree.insert(1, b'x')
    sizes = [1000, 3000, 5000]
    for size in sizes:
        tree[1] = bytes((size % 251,)) * size
    recs = sub.pull(100)
    # insert + three overwrites
    assert len(recs) == 4
    for rec, size in zip(recs[1:], sizes):
        assert rec.changes[0].content == bytes((size % 251,)) * size
    sub.acknowledge(recs[-1].position)
    tree.checkpoint()
    tree.close()

    reopened = BPlusTree(db_path, page_size=512, order=8, value_size=32)
    assert reopened.open_subscription('s').pull(100) == []
    reopened.close()
