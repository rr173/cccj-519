"""Functional tests for snapshot-based backup and disaster recovery."""
import os

import pytest

from bplustree import (
    BPlusTree, BackupError, BackupMismatchError,
    create_full_backup, create_incremental_backup,
    restore_full_backup, apply_incremental_backup,
)
from bplustree.backup import MANIFEST_NAME, PAGES_NAME


@pytest.fixture
def paths(tmp_path):
    return {
        'src': str(tmp_path / 'src.db'),
        'full': str(tmp_path / 'full'),
        'full2': str(tmp_path / 'full2'),
        'inc': str(tmp_path / 'inc'),
        'inc2': str(tmp_path / 'inc2'),
        'inc3': str(tmp_path / 'inc3'),
        'standby': str(tmp_path / 'standby.db'),
        'standby2': str(tmp_path / 'standby2.db'),
    }


def build_library(path):
    tree = BPlusTree(path, order=8, value_size=16)
    for i in range(1, 41):
        tree.insert(i, ('body-%04d-' % i).encode() * 4)
    tree.submit_batch([
        {'sample': 1, 'barcode': 'B001'},
        {'sample': 2, 'barcode': 'B002'},
        {'sample': 3, 'barcode': 'B003'},
        {'sample': 4, 'barcode': 'B004'},
    ])
    return tree


def dump_state(tree):
    return {
        'items': dict(tree.items()),
        'barcodes': {k: tree.barcode_of(k) for k in tree.keys()},
        'scans': {b: tree.scan(b) for b in
                  ('B001', 'B002', 'B003', 'B004', 'NOPE')},
        'len': len(tree),
    }


def dump_snapshot(snapshot):
    return {
        'items': dict(snapshot.items()),
        'barcodes': {k: snapshot.barcode_of(k) for k in snapshot.keys()},
        'scans': {b: snapshot.scan(b) for b in
                  ('B001', 'B002', 'B003', 'B004', 'NOPE')},
        'len': len(list(snapshot.keys())),
    }


def assert_state_equals(state, tree):
    restored = dump_state(tree)
    assert restored == state


def test_full_backup_round_trip(paths):
    tree = build_library(paths['src'])
    with tree.snapshot() as snap:
        expected = dump_snapshot(snap)
        create_full_backup(snap, paths['full'])

    restore_full_backup(paths['full'], paths['standby'])
    with BPlusTree(paths['standby'], order=8, value_size=16) as standby:
        assert_state_equals(expected, standby)
        # It is a plain database carrying the backup identity marker
        assert standby._mem.backup_id is not None
    tree.close()


def test_backup_only_contains_online_files(paths):
    tree = build_library(paths['src'])
    tree.create_draft('qa-1')
    tree.register_subscription('reporter')
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])

    names = sorted(os.listdir(paths['full']))
    assert names == [MANIFEST_NAME, PAGES_NAME]
    restore_full_backup(paths['full'], paths['standby'])
    with BPlusTree(paths['standby'], order=8, value_size=16) as standby:
        # Drafts and subscriptions are not delivered
        assert standby.list_draft_names() == []
        assert standby.list_subscription_names() == []
    assert not os.path.exists(paths['standby'] + '.drafts')
    tree.close()


def test_snapshot_state_is_frozen_during_backup(paths):
    tree = build_library(paths['src'])
    with tree.snapshot() as old_snap:
        expected_old = dump_snapshot(old_snap)
        # The source keeps mutating and merges its WAL while the read
        # transaction stays open
        tree.submit_batch([
            {'sample': 1, 'content': b'after-snapshot!!'},
            {'sample': 2, 'barcode': 'B003'},
            {'sample': 3, 'barcode': 'B002'},
        ])
        tree.insert(999, b'new-sample-body!!')
        tree.checkpoint()
        create_full_backup(old_snap, paths['full'])

    restore_full_backup(paths['full'], paths['standby'])
    with BPlusTree(paths['standby'], order=8, value_size=16) as standby:
        assert_state_equals(expected_old, standby)
        assert 999 not in standby
        assert standby.get(1) != b'after-snapshot!!'
    tree.close()


def test_incremental_covers_replace_swap_unbind_and_insert(paths):
    tree = build_library(paths['src'])
    with tree.snapshot() as base_snap:
        base_state = dump_snapshot(base_snap)
        create_full_backup(base_snap, paths['full'])

    tree.submit_batch([
        {'sample': 1, 'content': b'replaced-body-01'},
        {'sample': 2, 'content': b'replaced-body-02',
         'barcode': 'B003'},               # swap B002/B003
        {'sample': 3, 'barcode': 'B002'},
        {'sample': 4, 'barcode': None},    # unbind
    ])
    tree.insert(50, b'fresh-sample-50!!!')
    tree.checkpoint()
    with tree.snapshot() as target_snap:
        target_state = dump_snapshot(target_snap)
        create_incremental_backup(target_snap, paths['full'], paths['inc'])

    restore_full_backup(paths['full'], paths['standby'])
    with BPlusTree(paths['standby'], order=8, value_size=16) as standby:
        assert_state_equals(base_state, standby)

    apply_incremental_backup(paths['inc'], paths['standby'])
    with BPlusTree(paths['standby'], order=8, value_size=16) as standby:
        assert_state_equals(target_state, standby)
        assert standby.scan('B002') == (3, tree.get(3))
        assert standby.scan('B003') == (2, b'replaced-body-02')
        assert standby.scan('B004') is None
        assert standby.barcode_of(4) is None
        assert standby.get(50) == b'fresh-sample-50!!!'
    tree.close()


def test_incremental_chain(paths):
    tree = build_library(paths['src'])
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    restore_full_backup(paths['full'], paths['standby'])

    base_dir = paths['full']
    for round_ in range(3):
        sample = 10 + round_
        tree.submit_batch([{
            'sample': sample,
            'content': ('round-%d' % round_).encode().ljust(16, b'!'),
            'barcode': 'R%d' % round_,
        }])
        tree.insert(100 + round_, ('new-%d' % round_).encode().ljust(16, b'#'))
        tree.checkpoint()
        inc_dir = (paths['inc'], paths['inc2'], paths['inc3'])[round_]
        with tree.snapshot() as snap:
            state = dump_snapshot(snap)
            create_incremental_backup(snap, base_dir, inc_dir)
        apply_incremental_backup(inc_dir, paths['standby'])
        with BPlusTree(paths['standby'], order=8,
                       value_size=16) as standby:
            assert_state_equals(state, standby)
        # Each new increment builds on the state just delivered
        base_dir = inc_dir
    tree.close()


def test_increment_rejected_for_wrong_full_backup(paths):
    tree = build_library(paths['src'])
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    tree.submit_batch([{'sample': 1, 'content': b'changed-1!!!!!!!'}])
    with tree.snapshot() as snap:
        create_incremental_backup(snap, paths['full'], paths['inc'])

    # A different full backup, from a different library state
    tree.submit_batch([{'sample': 2, 'content': b'changed-2!!!!!!!'}])
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full2'])
    restore_full_backup(paths['full'], paths['standby'])
    restore_full_backup(paths['full2'], paths['standby2'])

    with pytest.raises(BackupMismatchError):
        apply_incremental_backup(paths['inc'], paths['standby2'])

    # The rejected standby is still fully openable and readable
    with BPlusTree(paths['standby2'], order=8,
                   value_size=16) as standby2:
        assert standby2.get(2) == b'changed-2!!!!!!!'
    # And the correct standby still accepts the increment
    apply_incremental_backup(paths['inc'], paths['standby'])
    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        assert standby.get(1) == b'changed-1!!!!!!!'
    tree.close()


def test_apply_is_idempotent(paths):
    tree = build_library(paths['src'])
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    tree.submit_batch([{'sample': 1, 'content': b'idempotent-body!'}])
    with tree.snapshot() as snap:
        target = dump_snapshot(snap)
        create_incremental_backup(snap, paths['full'], paths['inc'])

    restore_full_backup(paths['full'], paths['standby'])
    apply_incremental_backup(paths['inc'], paths['standby'])
    # Re-submitting the same increment is a successful no-op
    apply_incremental_backup(paths['inc'], paths['standby'])
    apply_incremental_backup(paths['inc'], paths['standby'])
    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        assert_state_equals(target, standby)
    tree.close()


def test_restored_database_is_read_writable(paths):
    tree = build_library(paths['src'])
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    restore_full_backup(paths['full'], paths['standby'])

    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        standby.insert(777, b'written-on-standby')
        standby[1] = b'replaced-on-standby'
        standby.submit_batch([
            {'sample': 777, 'barcode': 'S777'},
            {'sample': 2, 'barcode': None},
        ])
        standby.checkpoint()
        assert standby.get(777) == b'written-on-standby'
        assert standby.get(1) == b'replaced-on-standby'
        assert standby.scan('S777') == (777, b'written-on-standby')
        assert standby.barcode_of(2) is None

    # Reopen to prove the writes themselves are durable
    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        assert standby.get(777) == b'written-on-standby'
        assert standby.scan('S777') == (777, b'written-on-standby')
    tree.close()


def test_empty_tree_backup(paths):
    tree = BPlusTree(paths['src'], order=8, value_size=16)
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    restore_full_backup(paths['full'], paths['standby'])
    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        assert len(standby) == 0
        assert list(standby.keys()) == []
        assert standby.scan('B001') is None
        standby.insert(1, b'first-after-restore')
        assert standby.get(1) == b'first-after-restore'
    tree.close()


def test_overflow_contents_are_backed_up(paths):
    tree = BPlusTree(paths['src'], order=8, value_size=16)
    payloads = {i: bytes([i % 256]) * 5000 for i in range(1, 6)}
    for i, payload in payloads.items():
        tree.insert(i, payload)
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    restore_full_backup(paths['full'], paths['standby'])
    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        for i, payload in payloads.items():
            assert standby.get(i) == payload
    tree.close()


def test_backup_directory_conflicts(paths):
    tree = build_library(paths['src'])
    os.makedirs(paths['full'])
    with open(os.path.join(paths['full'], 'junk'), 'wb') as f:
        f.write(b'x')
    with tree.snapshot() as snap:
        with pytest.raises(BackupError):
            create_full_backup(snap, paths['full'])
    tree.close()


def test_restore_refuses_existing_target(paths):
    tree = build_library(paths['src'])
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    restore_full_backup(paths['full'], paths['standby'])
    with pytest.raises(BackupError):
        restore_full_backup(paths['full'], paths['standby'])
    tree.close()


def test_corrupt_manifest_is_rejected(paths):
    tree = build_library(paths['src'])
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    with open(os.path.join(paths['full'], MANIFEST_NAME), 'wb') as f:
        f.write(b'{not json')
    with pytest.raises(BackupError):
        restore_full_backup(paths['full'], paths['standby'])
    tree.close()


def test_incremental_is_smaller_than_full(paths):
    tree = build_library(paths['src'])
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    full_bytes = sum(
        os.path.getsize(os.path.join(paths['full'], name))
        for name in os.listdir(paths['full']))
    tree.submit_batch([{'sample': 1, 'content': b'tiny-change-here'}])
    with tree.snapshot() as snap:
        create_incremental_backup(snap, paths['full'], paths['inc'])
    inc_bytes = sum(
        os.path.getsize(os.path.join(paths['inc'], name))
        for name in os.listdir(paths['inc']))
    assert inc_bytes < full_bytes // 5
    tree.close()


def test_backup_of_uncheckpointed_wal_state(paths):
    """A state committed only in the WAL is backed up and restored."""
    tree = BPlusTree(paths['src'], order=8, value_size=16)
    tree.insert(1, b'wal-only-body!!!')
    tree.submit_batch([{'sample': 1, 'barcode': 'W1'}])
    # No checkpoint: the tree file itself is still empty
    assert os.path.getsize(paths['src']) == 0
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    restore_full_backup(paths['full'], paths['standby'])
    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        assert standby.get(1) == b'wal-only-body!!!'
        assert standby.scan('W1') == (1, b'wal-only-body!!!')
    tree.close()


def test_restored_library_supports_drafts_and_subscriptions(paths):
    tree = build_library(paths['src'])
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    restore_full_backup(paths['full'], paths['standby'])

    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        draft = standby.create_draft('d1')
        draft.submit_batch([{'sample': 1, 'content': b'draft-body-here!'}])
        draft.publish()
        subscription = standby.register_subscription('s1')
        standby.insert(200, b'second-sample!!!')
        records = subscription.pull(max_records=10)
        assert records
        subscription.acknowledge(records[-1].position)
        standby.checkpoint()

    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        assert standby.get(1) == b'draft-body-here!'
        assert standby.draft_exists('d1')
        assert standby.subscription_exists('s1')
        assert standby.open_subscription('s1') is not None
    tree.close()


def test_backup_survives_overflow_page_recycling(paths):
    tree = BPlusTree(paths['src'], order=8, value_size=16)
    for i in range(1, 40):
        tree.insert(i, bytes([i]) * 3000)
    tree.checkpoint()
    with tree.snapshot() as snap:
        create_full_backup(snap, paths['full'])
    # Repeated replacements recycle overflow pages through the freelist
    for cycle in range(4):
        tree.submit_batch([
            {'sample': i, 'content': bytes([cycle + 10]) * 3000}
            for i in range(1, 40)
        ])
        tree.checkpoint()
    tree.insert(40, b'recycled-new-sample')
    tree.checkpoint()
    with tree.snapshot() as snap:
        expected = {k: snap.get(k) for k in snap.keys()}
        create_incremental_backup(snap, paths['full'], paths['inc'])

    restore_full_backup(paths['full'], paths['standby'])
    apply_incremental_backup(paths['inc'], paths['standby'])
    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        assert len(standby) == len(expected)
        for key, value in expected.items():
            assert standby.get(key) == value
        assert standby.get(40) == b'recycled-new-sample'
    tree.close()


def test_manifest_fingerprints_match_visible_state(paths):
    from bplustree.backup import _fingerprint
    tree = build_library(paths['src'])
    with tree.snapshot() as snap:
        full_manifest = create_full_backup(snap, paths['full'])
        assert full_manifest['fingerprint'] == _fingerprint(snap)
    tree.submit_batch([{'sample': 1, 'content': b'changed-1!!!!!!!'}])
    with tree.snapshot() as snap:
        inc_manifest = create_incremental_backup(
            snap, paths['full'], paths['inc'])
        assert inc_manifest['fingerprint'] == _fingerprint(snap)
        assert (inc_manifest['base_fingerprint'] ==
                full_manifest['fingerprint'])
    tree.close()


def test_backup_across_multiple_wal_merges(paths):
    """Pages read through retired segments still backup correctly."""
    tree = build_library(paths['src'])
    tree.checkpoint()
    held = tree.snapshot()
    try:
        # Several batches, each merged while the read transaction is held,
        # so its pages increasingly live in retired pre-image segments
        for round_ in range(4):
            tree.submit_batch([
                {'sample': 1 + round_,
                 'content': ('round-%d-body!!' % round_).encode().ljust(
                     16, b'!')},
                {'sample': 10 + round_, 'barcode': 'R%d' % round_},
            ])
            tree.insert(500 + round_,
                        ('new-%d' % round_).encode().ljust(16, b'#'))
            tree.checkpoint()

        with tree.snapshot() as latest:
            create_full_backup(held, paths['full'])
            create_incremental_backup(
                latest, paths['full'], paths['inc'])
            held_state = dump_snapshot(held)
            latest_state = dump_snapshot(latest)
    finally:
        held.close()

    restore_full_backup(paths['full'], paths['standby'])
    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        assert_state_equals(held_state, standby)

    apply_incremental_backup(paths['inc'], paths['standby'])
    with BPlusTree(paths['standby'], order=8,
                   value_size=16) as standby:
        assert_state_equals(latest_state, standby)
    tree.close()
