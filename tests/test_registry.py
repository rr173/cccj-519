import threading

import pytest

from bplustree import BPlusTree, BatchError


@pytest.fixture
def db_path(tmp_path):
    return str(tmp_path / 'test.db')


@pytest.fixture
def tree(db_path):
    t = BPlusTree(db_path, order=8, value_size=16)
    yield t
    t.close()


@pytest.fixture
def samples(tree):
    """A tree with samples 17 and 29, like the lab's."""
    tree.insert(17, b'content-of-17')
    tree.insert(29, b'content-of-29')
    return {17: b'content-of-17', 29: b'content-of-29'}


def test_scan_unregistered_barcode(tree, samples):
    assert tree.scan('A014') is None


def test_scan_invalid_barcode(tree, samples):
    for bad in ('', 'A014é', 'x' * 65, 42, None):
        with pytest.raises(ValueError):
            tree.scan(bad)


def test_register_and_scan(tree, samples):
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    assert tree.scan('A014') == (17, b'content-of-17')
    assert tree.scan('A015') is None
    assert tree.barcode_of(17) == 'A014'
    assert tree.barcode_of(29) is None


def test_barcode_is_case_sensitive(tree, samples):
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    assert tree.scan('a014') is None
    tree.submit_batch([{'sample': 29, 'barcode': 'a014'}])
    assert tree.scan('A014') == (17, b'content-of-17')
    assert tree.scan('a014') == (29, b'content-of-29')


def test_barcode_belongs_to_one_sample(tree, samples):
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    with pytest.raises(BatchError):
        tree.submit_batch([{'sample': 29, 'barcode': 'A014'}])
    # The failed batch changed nothing
    assert tree.scan('A014') == (17, b'content-of-17')
    assert tree.barcode_of(29) is None


def test_sample_has_at_most_one_barcode(tree, samples):
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    tree.submit_batch([{'sample': 17, 'barcode': 'B999'}])
    assert tree.scan('A014') is None
    assert tree.scan('B999') == (17, b'content-of-17')
    assert tree.barcode_of(17) == 'B999'


def test_unbind(tree, samples):
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    tree.submit_batch([{'sample': 17, 'barcode': None}])
    assert tree.scan('A014') is None
    assert tree.barcode_of(17) is None
    # The barcode is free again
    tree.submit_batch([{'sample': 29, 'barcode': 'A014'}])
    assert tree.scan('A014') == (29, b'content-of-29')


def test_unbind_never_bound_sample(tree, samples):
    tree.submit_batch([{'sample': 17, 'barcode': None}])
    assert tree.barcode_of(17) is None


def test_swap_barcodes_in_one_batch(tree, samples):
    tree.submit_batch([
        {'sample': 17, 'barcode': 'A014'},
        {'sample': 29, 'barcode': 'B220'},
    ])
    tree.submit_batch([
        {'sample': 17, 'barcode': 'B220'},
        {'sample': 29, 'barcode': 'A014'},
    ])
    assert tree.scan('A014') == (29, b'content-of-29')
    assert tree.scan('B220') == (17, b'content-of-17')


def test_batch_with_content_replacement(tree, samples):
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    tree.submit_batch([
        {'sample': 17, 'barcode': 'C000', 'content': b'new-content-17'},
    ])
    assert tree.scan('C000') == (17, b'new-content-17')
    assert tree.scan('A014') is None
    assert tree.get(17) == b'new-content-17'


def test_content_only_replacement_preserves_barcode(tree, samples):
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    tree.submit_batch([{'sample': 17, 'content': b'replaced'}])
    assert tree.scan('A014') == (17, b'replaced')

    # Plain writes through the classic API preserve the barcode too
    tree[17] = b'replaced-again'
    assert tree.scan('A014') == (17, b'replaced-again')
    tree.insert(17, b'and-again', replace=True)
    assert tree.scan('A014') == (17, b'and-again')


def test_barcode_ops_preserve_content(tree, samples):
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    tree.submit_batch([{'sample': 17, 'barcode': 'B001'}])
    tree.submit_batch([{'sample': 17, 'barcode': None}])
    tree.submit_batch([{'sample': 17, 'barcode': 'C002'}])
    assert tree.get(17) == b'content-of-17'


def test_batch_rejects_unknown_sample(tree, samples):
    with pytest.raises(BatchError):
        tree.submit_batch([{'sample': 999, 'barcode': 'A014'}])
    assert tree.scan('A014') is None


def test_batch_rejects_duplicate_sample(tree, samples):
    with pytest.raises(BatchError):
        tree.submit_batch([
            {'sample': 17, 'barcode': 'A014'},
            {'sample': 17, 'barcode': 'B001'},
        ])
    assert tree.scan('A014') is None
    assert tree.scan('B001') is None


def test_batch_rejects_intra_batch_barcode_conflict(tree, samples):
    with pytest.raises(BatchError):
        tree.submit_batch([
            {'sample': 17, 'barcode': 'A014'},
            {'sample': 29, 'barcode': 'A014'},
        ])
    assert tree.scan('A014') is None


def test_batch_rejects_invalid_barcode(tree, samples):
    for bad in ('', 'é', 'x' * 65, 12, b'A014'):
        with pytest.raises(BatchError):
            tree.submit_batch([{'sample': 17, 'barcode': bad}])
    assert tree.barcode_of(17) is None


def test_batch_rejects_bad_shapes(tree, samples):
    for bad in (
        [{'barcode': 'A014'}],                    # no sample
        [{'sample': '17', 'barcode': 'A014'}],    # sample not an int
        [{'sample': True, 'barcode': 'A014'}],    # bool is not a sample
        [{'sample': -1, 'barcode': 'A014'}],      # out of range
        [{'sample': 1 << 64, 'barcode': 'A014'}],  # out of range
        [{'sample': 17, 'content': 'not-bytes'}],
        [{'sample': 17, 'unknown-key': 1}],
        ['not-a-mapping'],
    ):
        with pytest.raises(BatchError):
            tree.submit_batch(bad)
    assert tree.barcode_of(17) is None


def test_failed_batch_is_atomic(tree, samples):
    """A rejected batch changes neither barcodes nor contents."""
    tree.submit_batch([
        {'sample': 17, 'barcode': 'A014'},
        {'sample': 29, 'barcode': 'B220'},
    ])
    with pytest.raises(BatchError):
        tree.submit_batch([
            {'sample': 17, 'content': b'should-not-stick'},
            {'sample': 29, 'barcode': 'A014'},      # conflict: owned by 17
        ])
    assert tree.get(17) == b'content-of-17'
    assert tree.scan('A014') == (17, b'content-of-17')
    assert tree.scan('B220') == (29, b'content-of-29')


def test_failed_batch_with_unknown_sample_is_atomic(tree, samples):
    with pytest.raises(BatchError):
        tree.submit_batch([
            {'sample': 17, 'content': b'should-not-stick'},
            {'sample': 999, 'barcode': 'A014'},
        ])
    assert tree.get(17) == b'content-of-17'
    assert tree.scan('A014') is None


def test_empty_batch_and_noop_ops(tree, samples):
    tree.submit_batch([])
    tree.submit_batch([{'sample': 17}])
    assert tree.barcode_of(17) is None
    # Re-registering the same barcode is a no-op, not a conflict
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    assert tree.scan('A014') == (17, b'content-of-17')


def test_scan_returns_exact_large_content(tree):
    content = bytes(range(256)) * 300  # 76800 bytes, overflows pages
    tree.insert(17, content)
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    assert tree.scan('A014') == (17, content)


def test_registry_is_persistent(db_path, tree, samples):
    tree.close()
    tree = BPlusTree(db_path, order=8, value_size=16)
    tree.submit_batch([
        {'sample': 17, 'barcode': 'A014'},
        {'sample': 29, 'barcode': 'B220'},
    ])
    tree.close()

    tree = BPlusTree(db_path, order=8, value_size=16)
    assert tree.scan('A014') == (17, b'content-of-17')
    assert tree.scan('B220') == (29, b'content-of-29')
    tree.submit_batch([{'sample': 17, 'barcode': None}])
    tree.checkpoint()
    tree.close()

    tree = BPlusTree(db_path, order=8, value_size=16)
    assert tree.scan('A014') is None
    assert tree.scan('B220') == (29, b'content-of-29')
    tree.close()


def test_legacy_database_without_registry(db_path):
    """Databases created before the registry existed can be used directly."""
    tree = BPlusTree(db_path, order=8, value_size=16)
    tree.insert(17, b'content-of-17')
    tree.close()

    # Simulate a file written before the registry existed: zeroed roots
    with open(db_path, 'r+b') as f:
        f.seek(24)
        f.write(bytes(8))

    tree = BPlusTree(db_path, order=8, value_size=16)
    # Old samples are initially unregistered
    assert tree.scan('A014') is None
    assert tree.barcode_of(17) is None
    # Reading, writing and iterating by sample number work as usual
    assert tree.get(17) == b'content-of-17'
    assert list(tree.keys()) == [17]
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    assert tree.scan('A014') == (17, b'content-of-17')
    tree.close()


def test_many_registrations_and_splits(tree):
    """Enough barcodes to force the registry trees to split repeatedly."""
    for i in range(300):
        tree.insert(i, 'content-{}'.format(i).encode())
    tree.submit_batch([
        {'sample': i, 'barcode': 'BC{:04d}'.format(i)} for i in range(300)
    ])
    for i in range(300):
        assert tree.scan('BC{:04d}'.format(i)) == (
            i, 'content-{}'.format(i).encode())
    # Rebind half of them, unbind a quarter
    tree.submit_batch([
        {'sample': i, 'barcode': 'XB{:04d}'.format(i)}
        for i in range(0, 300, 2)
    ])
    tree.submit_batch([
        {'sample': i, 'barcode': None} for i in range(1, 300, 4)
    ])
    for i in range(300):
        if i % 2 == 0:
            assert tree.scan('XB{:04d}'.format(i)) == (
                i, 'content-{}'.format(i).encode())
            assert tree.scan('BC{:04d}'.format(i)) is None
        elif i % 4 == 1:
            assert tree.scan('BC{:04d}'.format(i)) is None
            assert tree.barcode_of(i) is None
        else:
            assert tree.scan('BC{:04d}'.format(i)) == (
                i, 'content-{}'.format(i).encode())


def test_snapshot_sees_open_time_state(tree, samples):
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    snap1 = tree.snapshot()
    tree.submit_batch([
        {'sample': 17, 'barcode': 'B220', 'content': b'new-17'},
        {'sample': 29, 'barcode': 'A014', 'content': b'new-29'},
    ])
    snap2 = tree.snapshot()

    # Each snapshot sees the complete ownership and contents of its time
    assert snap1.scan('A014') == (17, b'content-of-17')
    assert snap1.scan('B220') is None
    assert snap1.get(17) == b'content-of-17'
    assert snap1.get(29) == b'content-of-29'
    assert snap1.barcode_of(29) is None

    assert snap2.scan('A014') == (29, b'new-29')
    assert snap2.scan('B220') == (17, b'new-17')
    assert snap2.get(17) == b'new-17'
    assert snap2.barcode_of(29) == 'A014'

    snap1.close()
    snap2.close()


def test_snapshot_sees_unqueried_samples(tree, samples):
    """The snapshot is consistent even for samples never read before."""
    snap1 = tree.snapshot()
    tree.submit_batch([{'sample': 29, 'barcode': 'A014',
                        'content': b'new-29'}])
    # Sample 29 was never read through snap1 before the batch
    assert snap1.get(29) == b'content-of-29'
    assert snap1.scan('A014') is None
    snap1.close()


def test_snapshot_survives_checkpoint(tree, samples):
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    snap1 = tree.snapshot()
    tree.submit_batch([
        {'sample': 17, 'barcode': 'B220', 'content': b'new-17'},
        {'sample': 29, 'barcode': 'A014', 'content': b'new-29'},
    ])
    snap2 = tree.snapshot()

    # More writes and a WAL merge while both snapshots are open
    for i in range(20):
        tree.insert(1000 + i, 'overflow-{}'.format(i).encode() * 40)
    tree.submit_batch([{'sample': 1000 + i, 'barcode': 'Z{:03d}'.format(i)}
                       for i in range(20)])
    tree.checkpoint()

    assert snap1.scan('A014') == (17, b'content-of-17')
    assert snap1.get(17) == b'content-of-17'
    assert snap1.scan('Z005') is None
    assert snap2.scan('A014') == (29, b'new-29')
    assert snap2.scan('Z005') is None
    assert tree.scan('Z005') == (1005, b'overflow-5' * 40)

    snap1.close()
    snap2.close()

    # Segments are collected once the snapshots are closed
    assert tree._mem._segments == {}


def test_snapshot_iteration(tree):
    for i in range(50):
        tree.insert(i, 'v{}'.format(i).encode())
    snap = tree.snapshot()
    for i in range(50, 100):
        tree.insert(i, 'v{}'.format(i).encode())
    assert list(snap.keys()) == list(range(50))
    assert list(snap.keys(slice(10, 13))) == [10, 11, 12]
    assert dict(snap.items(slice(10, 13))) == {
        10: b'v10', 11: b'v11', 12: b'v12'}
    assert 49 in snap
    assert 60 not in snap
    snap.close()
    assert list(tree.keys()) == list(range(100))


def test_snapshot_closed_tree(tree, samples):
    snap = tree.snapshot()
    tree.close()
    with pytest.raises(ValueError):
        snap.get(17)
    snap.close()


def test_snapshot_context_manager(tree, samples):
    with tree.snapshot() as snap:
        assert snap.get(17) == b'content-of-17'
    with pytest.raises(ValueError):
        snap.get(17)


def test_snapshot_survives_multiple_checkpoints(tree, samples):
    """A snapshot stays consistent across several WAL merges."""
    tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    snap = tree.snapshot()
    for round_ in range(3):
        tree.submit_batch([
            {'sample': 17, 'barcode': 'R{}'.format(round_),
             'content': 'content-round-{}'.format(round_).encode()},
        ])
        tree.checkpoint()
    assert snap.scan('A014') == (17, b'content-of-17')
    assert snap.get(17) == b'content-of-17'
    assert tree.scan('R2') == (17, b'content-round-2')
    snap.close()
    assert tree._mem._segments == {}


def test_segments_collected_per_snapshot(tree, samples):
    """A segment is discarded once no open snapshot can still need it."""
    snap1 = tree.snapshot()
    tree.submit_batch([{'sample': 17, 'barcode': 'A014',
                        'content': b'new-17'}])
    tree.checkpoint()
    assert len(tree._mem._segments) == 1

    snap2 = tree.snapshot()
    tree.submit_batch([{'sample': 29, 'barcode': 'B220',
                        'content': b'new-29'}])
    tree.checkpoint()
    assert len(tree._mem._segments) == 2

    # snap1's retirement frees the first segment even though snap2 is open
    snap1.close()
    assert len(tree._mem._segments) == 1
    assert snap2.scan('A014') == (17, b'new-17')
    assert snap2.scan('B220') is None
    snap2.close()
    assert tree._mem._segments == {}


def test_interleaved_batches_have_consistent_order(tree, samples):
    """Competing for the same free barcode: at most one batch succeeds."""
    barrier = threading.Barrier(8)
    successes = []
    errors = []

    def compete(i):
        barrier.wait()
        try:
            tree.submit_batch([{'sample': 100 + i, 'barcode': 'SHARED'}])
        except BatchError as exc:
            errors.append(exc)
        else:
            successes.append(i)

    for i in range(8):
        tree.insert(100 + i, 'c{}'.format(i).encode())
    threads = [threading.Thread(target=compete, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(successes) == 1
    assert len(errors) == 7
    winner = successes[0]
    assert tree.scan('SHARED') == (100 + winner, 'c{}'.format(winner).encode())


def test_interleaved_disjoint_batches_all_apply(tree):
    """Legal interleaved batches take effect in some consistent order."""
    for i in range(64):
        tree.insert(i, 'c{}'.format(i).encode())

    def register(i):
        tree.submit_batch([{'sample': i, 'barcode': 'BC{:03d}'.format(i)}])

    threads = [threading.Thread(target=register, args=(i,)) for i in range(64)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    for i in range(64):
        assert tree.scan('BC{:03d}'.format(i)) == (
            i, 'c{}'.format(i).encode())


def test_concurrent_scans_and_batches(tree):
    for i in range(32):
        tree.insert(i, 'c{}'.format(i).encode())
    tree.submit_batch([{'sample': i, 'barcode': 'BC{:03d}'.format(i)}
                       for i in range(32)])
    stop = threading.Event()
    failures = []

    def scanner():
        while not stop.is_set():
            for i in range(32):
                rv = tree.scan('BC{:03d}'.format(i))
                if rv != (i, 'c{}'.format(i).encode()):
                    failures.append((i, rv))

    def rewriter():
        for round_ in range(10):
            tree.submit_batch([
                {'sample': i, 'content': 'c{}'.format(i).encode()}
                for i in range(32)
            ])

    threads = ([threading.Thread(target=scanner) for _ in range(4)] +
               [threading.Thread(target=rewriter) for _ in range(2)])
    for t in threads:
        t.start()
    for t in threads[4:]:
        t.join()
    stop.set()
    for t in threads[:4]:
        t.join()
    assert failures == []
