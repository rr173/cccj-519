from functools import partial
from logging import getLogger
from typing import Optional, Union, Iterator, Iterable

from . import utils
from .const import ENDIAN, TreeConf
from .entry import Record, Reference, OpaqueData
from .memory import FileMemory
from .node import (
    Node, LonelyRootNode, RootNode, InternalNode, LeafNode, OverflowNode
)
from .registry import (
    BatchError, MISSING, TOMBSTONE, RegistryTree, descend_page,
    normalize_batch, registry_tree_confs, small_tree_conf,
    validate_barcode, SAMPLE_NUMBER_BYTES,
)
from .drafts import (
    DraftManager, DraftConflictError, DRAFT_NAME_MAX_BYTES,
)
from .subscriptions import SubscriptionManager, Subscription
from .serializer import Serializer, IntSerializer, StrSerializer


logger = getLogger(__name__)


class BPlusTree:

    __slots__ = ['_filename', '_tree_conf', '_mem',
                 '_is_open', 'LonelyRootNode', 'RootNode', 'InternalNode',
                 'LeafNode', 'OverflowNode', 'Record', 'Reference',
                 '_b2s_conf', '_s2b_conf', '_b2s', '_s2b',
                 '_ver_conf', '_pub_conf', '_ver', '_pub', '_drafts',
                 '_track_online_versions', '_subscriptions']

    # ######################### Public API ################################

    def __init__(self, filename: str, page_size: int= 4096, order: int=100,
                 key_size: int=8, value_size: int=32, cache_size: int=64,
                 serializer: Optional[Serializer]=None,
                 _manage_drafts: bool=True, _track_versions: bool=True):
        self._filename = filename
        self._tree_conf = TreeConf(
            page_size, order, key_size, value_size,
            serializer or IntSerializer()
        )
        self._create_partials()
        self._mem = FileMemory(filename, self._tree_conf,
                               cache_size=cache_size)
        try:
            metadata = self._mem.get_metadata()
        except ValueError:
            self._initialize_empty_tree()
        else:
            self._root_node_page, self._tree_conf = metadata
            # Re-create the partials with the conf stored in the file
            self._create_partials()
        self._b2s_conf, self._s2b_conf = registry_tree_confs(
            self._tree_conf.page_size, self._tree_conf.order
        )
        self._b2s = RegistryTree(self._mem, self._b2s_conf, 'b2s')
        self._s2b = RegistryTree(self._mem, self._s2b_conf, 's2b')
        # Per-sample last-modification sequence (draft staleness checks) and
        # draft-name -> successful publish sequence (idempotent publish)
        self._ver_conf = small_tree_conf(
            self._tree_conf.page_size, self._tree_conf.order,
            SAMPLE_NUMBER_BYTES, SAMPLE_NUMBER_BYTES, IntSerializer())
        self._pub_conf = small_tree_conf(
            self._tree_conf.page_size, self._tree_conf.order,
            DRAFT_NAME_MAX_BYTES, SAMPLE_NUMBER_BYTES, StrSerializer())
        self._ver = RegistryTree(self._mem, self._ver_conf, 'ver')
        self._pub = RegistryTree(self._mem, self._pub_conf, 'pub')
        self._is_open = True
        # The online library tracks per-sample modification sequences for
        # draft conflict checks; private draft delta databases do not.
        self._track_online_versions = _track_versions
        # Loads persisted named drafts and adopts their durable baseline
        # segments. Delta draft databases are opened with _manage_drafts=False
        # so construction does not recurse into another manager.
        self._drafts = DraftManager(self) if _manage_drafts else None
        # Named commit-stream subscriptions only exist on the online library;
        # private draft delta databases never publish an event stream.
        self._subscriptions = (
            SubscriptionManager(self) if _manage_drafts else None)

    def close(self):
        # Close private draft delta databases before the online memory, so
        # their WALs are merged and their files released cleanly.
        if self._drafts is not None:
            self._drafts.close_all()
        with self._mem.write_transaction:
            if not self._is_open:
                logger.info('Tree is already closed')
                return

            # Open snapshots cannot survive the tree being closed
            for snapshot in self._mem._snapshots:
                snapshot._closed = True
            self._mem._snapshots.clear()

            self._mem.close()
            self._is_open = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def checkpoint(self):
        with self._mem.write_transaction:
            self._mem.perform_checkpoint(reopen_wal=True)

    def insert(self, key, value: bytes, replace=False):
        """Insert a value in the tree.

        :param key: The key at which the value will be recorded, must be of the
                    same type used by the Serializer
        :param value: The value to record in bytes
        :param replace: If True, already existing value will be overridden,
                        otherwise a ValueError is raised.
        """
        if not isinstance(value, bytes):
            raise ValueError('Values must be bytes objects')

        with self._mem.write_transaction:
            self._insert_unlocked(key, value, replace)

    def _insert_unlocked(self, key, value: bytes, replace=False):
        """Body of :meth:`insert`, caller must hold the write transaction."""
        node = self._search_in_tree(key, self._root_node)

        # Check if a record with the key already exists
        try:
            existing_record = node.get_entry(key)
        except ValueError:
            pass
        else:
            if not replace:
                raise ValueError('Key {} already exists'.format(key))

            old_value = self._get_value_from_record(existing_record)
            self._replace_record_value(existing_record, value)
            self._mem.set_node(node)
            if old_value != value:
                # Existing sample: stamp its version (draft conflict checks)
                # and publish the change on the subscription stream.
                self._commit_online_change([key], stamp_versions=True)
            return

        if len(value) <= self._tree_conf.value_size:
            record = self.Record(key, value=value)
        else:
            # Record values exceeding the max value_size must be placed
            # into overflow pages
            first_overflow_page = self._create_overflow(value)
            record = self.Record(key, value=None,
                                 overflow_page=first_overflow_page)

        if node.can_add_entry:
            node.insert_entry(record)
            self._mem.set_node(node)
        else:
            node.insert_entry(record)
            self._split_leaf(node)

        # A brand new sample is itself an online change that subscribers must
        # receive, including its current barcode binding (usually none). The
        # subscription stream is specific to integer sample keys; generic
        # trees keyed by UUIDs or strings simply have none. New samples are
        # not version-stamped because draft conflict detection only applies
        # to samples that already existed when the draft was created.
        if isinstance(key, int) and not isinstance(key, bool):
            self._commit_online_change([key], stamp_versions=False)

    def batch_insert(self, iterable: Iterable):
        """Insert many elements in the tree at once.

        The iterable object must yield tuples (key, value) in ascending order.
        All keys to insert must be bigger than all keys currently in the tree.
        All inserts happen in a single transaction. This is way faster than
        manually inserting in a loop.
        """
        node = None
        inserted_keys = []
        with self._mem.write_transaction:

            for key, value in iterable:
                inserted_keys.append(key)

                if node is None:
                    node = self._search_in_tree(key, self._root_node)

                try:
                    biggest_entry = node.biggest_entry
                except IndexError:
                    biggest_entry = None
                if biggest_entry and key <= biggest_entry.key:
                    raise ValueError('Keys to batch insert must be sorted and '
                                     'bigger than keys currently in the tree')

                if len(value) <= self._tree_conf.value_size:
                    record = self.Record(key, value=value)
                else:
                    # Record values exceeding the max value_size must be placed
                    # into overflow pages
                    first_overflow_page = self._create_overflow(value)
                    record = self.Record(key, value=None,
                                         overflow_page=first_overflow_page)

                if node.can_add_entry:
                    node.insert_entry_at_the_end(record)
                else:
                    node.insert_entry_at_the_end(record)
                    self._split_leaf(node)
                    node = None

            if node is not None:
                self._mem.set_node(node)

            # The whole batch is one online commit on the subscription
            # stream, which only applies to integer sample keys. Batched
            # samples are all new, so they do not get version stamps.
            sample_keys = [
                key for key in inserted_keys
                if isinstance(key, int) and not isinstance(key, bool)
            ]
            if sample_keys:
                self._commit_online_change(sample_keys, stamp_versions=False)

    def get(self, key, default=None) -> bytes:
        with self._mem.read_transaction:
            return self._get_unlocked(key, default)

    def __contains__(self, item):
        with self._mem.read_transaction:
            o = object()
            return False if self.get(item, default=o) is o else True

    def __setitem__(self, key, value):
        self.insert(key, value, replace=True)

    def __getitem__(self, item):
        with self._mem.read_transaction:

            if isinstance(item, slice):
                # Returning a dict is the most sensible thing to do
                # as a method cannot return a sometimes a generator
                # and sometimes a normal value
                rv = dict()
                for record in self._iter_slice(item):
                    rv[record.key] = self._get_value_from_record(record)
                return rv

            else:
                rv = self.get(item)
                if rv is None:
                    raise KeyError(item)
                return rv

    def __len__(self):
        with self._mem.read_transaction:
            node = self._left_record_node
            rv = 0
            while True:
                rv += len(node.entries)
                if not node.next_page:
                    return rv
                node = self._mem.get_node(node.next_page)

    def __length_hint__(self):
        with self._mem.read_transaction:
            node = self._root_node
            if isinstance(node, LonelyRootNode):
                # Assume that the lonely root node is half full
                return node.max_children // 2
            # Assume that there are no holes in pages
            last_page = self._mem.last_page
            # Assume that 70% of nodes in a tree carry values
            num_leaf_nodes = int(last_page * 0.70)
            # Assume that every leaf node is half full
            num_records_per_leaf_node = int(
                (node.max_children + node.min_children) / 2
            )
            return num_leaf_nodes * num_records_per_leaf_node

    def __iter__(self, slice_: Optional[slice]=None):
        if not slice_:
            slice_ = slice(None)
        with self._mem.read_transaction:
            for record in self._iter_slice(slice_):
                yield record.key

    keys = __iter__

    def items(self, slice_: Optional[slice]=None) -> Iterator[tuple]:
        if not slice_:
            slice_ = slice(None)
        with self._mem.read_transaction:
            for record in self._iter_slice(slice_):
                yield record.key, self._get_value_from_record(record)

    def values(self, slice_: Optional[slice]=None) -> Iterator[bytes]:
        if not slice_:
            slice_ = slice(None)
        with self._mem.read_transaction:
            for record in self._iter_slice(slice_):
                yield self._get_value_from_record(record)

    def __bool__(self):
        with self._mem.read_transaction:
            for _ in self:
                return True
            return False

    def __repr__(self):
        return '<BPlusTree: {} {}>'.format(self._filename, self._tree_conf)

    # #################### Barcode registry API ###########################

    def scan(self, barcode: str) -> Optional[tuple]:
        """Look up which sample a barcode is currently registered to.

        Return a tuple (sample number, exact current content of the sample),
        or None if the barcode is not registered.
        """
        validate_barcode(barcode)
        with self._mem.read_transaction:
            owner = self._b2s.get(barcode)
            if not owner:
                return None
            sample = int.from_bytes(owner, ENDIAN)
            content = self._get_unlocked(sample)
            assert content is not None
            return sample, content

    def barcode_of(self, sample: int) -> Optional[str]:
        """The barcode currently registered to a sample, or None."""
        with self._mem.read_transaction:
            value = self._s2b.get(sample)
            if not value:
                return None
            return value.decode('ascii')

    def submit_batch(self, operations):
        """Atomically apply a batch of barcode and content operations.

        `operations` is an iterable of mappings, one per sample number:

        - ``{'sample': 17, 'barcode': 'A014'}`` registers barcode 'A014' to
          sample 17, replacing any barcode the sample had before,
        - ``{'sample': 17, 'barcode': None}`` unbinds the sample's barcode,
        - ``{'sample': 17, 'content': b'...'}`` replaces the sample's
          content and keeps its barcode,
        - both keys may be combined; ``{'sample': 17}`` alone is a no-op.

        Every sample number may appear at most once and must already exist
        in the tree. Conflicts are judged on the final ownership of the
        whole batch, so two samples may swap barcodes within one batch. If
        anything is invalid the whole batch is rejected with BatchError and
        neither barcodes nor contents are modified.
        """
        ops = normalize_batch(operations)
        with self._mem.write_transaction:
            self._ensure_registry()
            for op in ops:
                if not self._exists_unlocked(op.sample):
                    raise BatchError(
                        'Unknown sample {}'.format(op.sample))
            self._check_barcode_conflicts(ops)
            changed_samples = set()
            for op in ops:
                if op.content is not MISSING:
                    old_content = self._get_unlocked(op.sample)
                    if old_content != op.content:
                        self._replace_content_unlocked(op.sample, op.content)
                        changed_samples.add(op.sample)
            changed_samples.update(self._apply_barcode_ops(ops))
            self._commit_online_change(changed_samples)

    def snapshot(self) -> 'Snapshot':
        """Open a read transaction on the current state of the tree.

        The returned Snapshot consistently sees the barcode ownerships and
        contents as of its open time, no matter which batches are committed
        or checkpoints are performed afterwards, until it is closed. Use it
        as a context manager or call its close() method when done.
        """
        return Snapshot(self)

    # ####################### Implementation ##############################

    @property
    def _root_node_page(self) -> int:
        return self._mem._root_node_page

    @_root_node_page.setter
    def _root_node_page(self, page: int):
        self._mem._root_node_page = page

    def _initialize_empty_tree(self):
        with self._mem.write_transaction:
            self._root_node_page = self._mem.next_available_page
            self._mem.set_node(self.LonelyRootNode(page=self._root_node_page))
            self._mem.set_metadata(None, None)

    def _create_partials(self):
        self.LonelyRootNode = partial(LonelyRootNode, self._tree_conf)
        self.RootNode = partial(RootNode, self._tree_conf)
        self.InternalNode = partial(InternalNode, self._tree_conf)
        self.LeafNode = partial(LeafNode, self._tree_conf)
        self.OverflowNode = partial(OverflowNode, self._tree_conf)
        self.Record = partial(Record, self._tree_conf)
        self.Reference = partial(Reference, self._tree_conf)

    @property
    def _root_node(self) -> Union['LonelyRootNode', 'RootNode']:
        root_node = self._mem.get_node(self._root_node_page)
        assert isinstance(root_node, (LonelyRootNode, RootNode))
        return root_node

    @property
    def _left_record_node(self) -> Union['LonelyRootNode', 'LeafNode']:
        node = self._root_node
        while not isinstance(node, (LonelyRootNode, LeafNode)):
            node = self._mem.get_node(node.smallest_entry.before)
        return node

    def _iter_slice(self, slice_: slice) -> Iterator[Record]:
        if slice_.step is not None:
            raise ValueError('Cannot iterate with a custom step')

        if (slice_.start is not None and slice_.stop is not None and
                slice_.start >= slice_.stop):
            raise ValueError('Cannot iterate backwards')

        if slice_.start is None:
            node = self._left_record_node
        else:
            node = self._search_in_tree(slice_.start, self._root_node)

        while True:
            for entry in node.entries:
                if slice_.start is not None and entry.key < slice_.start:
                    continue

                if slice_.stop is not None and entry.key >= slice_.stop:
                    return

                yield entry

            if node.next_page:
                node = self._mem.get_node(node.next_page)
            else:
                return

    def _search_in_tree(self, key, node) -> 'Node':
        if isinstance(node, (LonelyRootNode, LeafNode)):
            return node

        child_node = self._mem.get_node(descend_page(node, key))
        child_node.parent = node
        return self._search_in_tree(key, child_node)

    def _split_leaf(self, old_node: 'Node'):
        """Split a leaf Node to allow the tree to grow."""
        parent = old_node.parent
        new_node = self.LeafNode(page=self._mem.next_available_page,
                                 next_page=old_node.next_page)
        new_entries = old_node.split_entries()
        new_node.entries = new_entries
        ref = self.Reference(new_node.smallest_key,
                             old_node.page, new_node.page)

        if isinstance(old_node, LonelyRootNode):
            # Convert the LonelyRoot into a Leaf
            old_node = old_node.convert_to_leaf()
            self._create_new_root(ref)
        elif parent.can_add_entry:
            parent.insert_entry(ref)
            self._mem.set_node(parent)
        else:
            parent.insert_entry(ref)
            self._split_parent(parent)

        old_node.next_page = new_node.page

        self._mem.set_node(old_node)
        self._mem.set_node(new_node)

    def _split_parent(self, old_node: Node):
        parent = old_node.parent
        new_node = self.InternalNode(page=self._mem.next_available_page)
        new_entries = old_node.split_entries()
        new_node.entries = new_entries

        ref = new_node.pop_smallest()
        ref.before = old_node.page
        ref.after = new_node.page

        if isinstance(old_node, RootNode):
            # Convert the Root into an Internal
            old_node = old_node.convert_to_internal()
            self._create_new_root(ref)
        elif parent.can_add_entry:
            parent.insert_entry(ref)
            self._mem.set_node(parent)
        else:
            parent.insert_entry(ref)
            self._split_parent(parent)

        self._mem.set_node(old_node)
        self._mem.set_node(new_node)

    def _create_new_root(self, reference: Reference):
        new_root = self.RootNode(page=self._mem.next_available_page)
        new_root.insert_entry(reference)
        self._root_node_page = new_root.page
        self._mem.set_metadata(None, None)
        self._mem.set_node(new_root)

    def _create_overflow(self, value: bytes) -> int:
        first_overflow_page = self._mem.next_available_page
        next_overflow_page = first_overflow_page

        iterator = utils.iter_slice(value, self.OverflowNode().max_payload)
        for slice_value, is_last in iterator:
            current_overflow_page = next_overflow_page

            if is_last:
                next_overflow_page = None
            else:
                next_overflow_page = self._mem.next_available_page

            overflow_node = self.OverflowNode(
                page=current_overflow_page, next_page=next_overflow_page
            )
            overflow_node.insert_entry_at_the_end(OpaqueData(data=slice_value))
            self._mem.set_node(overflow_node)

        return first_overflow_page

    def _traverse_overflow(self, first_overflow_page: int):
        """Yield all Nodes of an overflow chain."""
        next_overflow_page = first_overflow_page
        while True:
            overflow_node = self._mem.get_node(next_overflow_page)
            yield overflow_node

            next_overflow_page = overflow_node.next_page
            if next_overflow_page is None:
                break

    def _read_from_overflow(self, first_overflow_page: int) -> bytes:
        """Collect all values of an overflow chain."""
        rv = bytearray()
        for overflow_node in self._traverse_overflow(first_overflow_page):
            rv.extend(overflow_node.smallest_entry.data)

        return bytes(rv)

    def _delete_overflow(self, first_overflow_page: int):
        """Delete all Nodes in an overflow chain."""
        for overflow_node in self._traverse_overflow(first_overflow_page):
            self._mem.del_node(overflow_node)

    def _get_value_from_record(self, record: Record) -> bytes:
        if record.value is not None:
            return record.value

        return self._read_from_overflow(record.overflow_page)

    def _get_unlocked(self, key, default=None) -> bytes:
        """get() without taking the read lock, for use within a transaction."""
        node = self._search_in_tree(key, self._root_node)
        try:
            record = node.get_entry(key)
        except ValueError:
            return default
        else:
            rv = self._get_value_from_record(record)
            assert isinstance(rv, bytes)
            return rv

    def _exists_unlocked(self, key) -> bool:
        """Whether a key exists. Caller must hold a transaction lock."""
        node = self._search_in_tree(key, self._root_node)
        try:
            node.get_entry(key)
        except ValueError:
            return False
        return True

    def _replace_record_value(self, record: Record, value: bytes):
        """Replace the value carried by a record in place."""
        if record.overflow_page:
            self._delete_overflow(record.overflow_page)

        if len(value) <= self._tree_conf.value_size:
            record.value = value
            record.overflow_page = None
        else:
            record.value = None
            record.overflow_page = self._create_overflow(value)

    def _replace_content_unlocked(self, key, value: bytes):
        """Replace the content of an existing sample.

        The barcode registered to the sample, if any, is left untouched.
        Caller must hold the write lock.
        """
        node = self._search_in_tree(key, self._root_node)
        record = node.get_entry(key)
        self._replace_record_value(record, value)
        self._mem.set_node(node)

    # ################## Barcode registry implementation ##################

    def _ensure_registry(self):
        """Create the registry trees if they do not exist yet.

        Databases created before the registry existed (or that never used
        it) have zeroed registry roots; their samples are all unregistered.
        Caller must hold the write lock.
        """
        if not self._mem._registry_roots['b2s']:
            self._b2s.initialize()
        if not self._mem._registry_roots['s2b']:
            self._s2b.initialize()

    def _check_barcode_conflicts(self, ops: list):
        """Reject the batch if its final barcode ownership is impossible.

        Conflicts are judged on the ownership once the whole batch is
        applied: a barcode may be taken over within the batch as long as its
        current owner gives it up in the same batch, which allows swaps.
        """
        final = {op.sample: op.barcode for op in ops
                 if op.barcode is not MISSING}

        assigned = dict()
        for sample, barcode in final.items():
            if barcode is None:
                continue
            other = assigned.get(barcode)
            if other is not None:
                raise BatchError(
                    'Barcode {!r} is assigned to both sample {} and sample '
                    '{} in the batch'.format(barcode, other, sample))
            assigned[barcode] = sample

        for sample, barcode in final.items():
            if barcode is None:
                continue
            owner_value = self._b2s.get(barcode)
            if not owner_value:
                continue
            owner = int.from_bytes(owner_value, ENDIAN)
            if owner == sample:
                continue
            if owner in final and final[owner] != barcode:
                # The current owner gives the barcode up within this batch
                continue
            raise BatchError(
                'Barcode {!r} is already registered to sample {}'.format(
                    barcode, owner))

    def _apply_barcode_ops(self, ops: list) -> list:
        """Apply the barcode changes of an already validated batch.

        Returns the sample numbers whose binding actually changed.
        """
        changed = list()
        for op in ops:
            if op.barcode is MISSING:
                continue
            old = self._s2b.get(op.sample) or None
            new = (None if op.barcode is None
                   else op.barcode.encode('ascii'))
            if old != new:
                changed.append((op.sample, old, new))

        # Detach all previous bindings first so that two samples can swap
        # barcodes within a single batch
        for sample, old, new in changed:
            if old is not None:
                self._b2s.set(old.decode('ascii'), TOMBSTONE)
            self._s2b.set(sample, new if new is not None else TOMBSTONE)
        for sample, old, new in changed:
            if new is not None:
                self._b2s.set(new.decode('ascii'),
                              sample.to_bytes(8, ENDIAN))
        return [sample for sample, _, _ in changed]

    # ############## Online change tracking and draft publish #############

    def _ensure_version_tree(self):
        """Create the per-sample version tree if absent. Caller holds write."""
        if not self._mem._registry_roots['ver']:
            self._ver.initialize()

    def _ensure_publish_tree(self):
        """Create the publish-result tree if absent. Caller holds write."""
        if not self._mem._registry_roots['pub']:
            self._pub.initialize()

    def _commit_online_change(self, changed_samples, stamp_versions=True):
        """Commit one effective online change on every auxiliary stream.

        Advances the global modification sequence, optionally stamps the
        per-sample version tree (used for draft conflict detection; only
        samples that already existed can be stamped meaningfully) and appends
        one event to the subscription stream, all inside the enclosing write
        transaction. The sequence counter, the version tree, the event
        payload and the sample/barcode changes therefore commit or roll back
        together. No-op calls (empty set) leave the sequence untouched.
        """
        if not changed_samples:
            return
        changed_samples = sorted(set(changed_samples))
        # Every effective online change advances the global sequence, even
        # when it does not stamp the per-sample version tree (new samples),
        # so subscription event positions stay dense and monotonic.
        if self._track_online_versions:
            seq = self._mem._online_seq + 1
            self._mem._online_seq = seq
            if stamp_versions:
                self._ensure_version_tree()
                seq_bytes = seq.to_bytes(SAMPLE_NUMBER_BYTES, ENDIAN)
                for sample in changed_samples:
                    self._ver.set(sample, seq_bytes)
            self._mem.set_metadata(None, None)
        if self._subscriptions is not None:
            self._subscriptions.record_event(
                self._mem._online_seq, changed_samples)

    def _bump_online_versions(self, changed_samples):
        """Deprecated alias kept for internal compatibility."""
        self._commit_online_change(changed_samples)

    def get_draft_publish_seq(self, name: str) -> Optional[int]:
        """The committed publish sequence of a draft name, or None."""
        value = self._pub.get(name)
        if value is None:
            return None
        return int.from_bytes(value, ENDIAN)

    def _commit_draft_publish(self, name: str, ops: list,
                              created_seq: int) -> int:
        """Atomically merge a draft's diff into the online library.

        `ops` is a list of normalized :class:`BatchOp` covering exactly the
        samples that differ from the draft creation state. All validation
        runs before any mutation so a rejection leaves the transaction (and
        therefore the online library and the draft) untouched. The publish
        outcome is recorded in the `pub` tree inside the same WAL commit,
        which makes publish idempotent and recoverable after a crash.
        """
        with self._mem.write_transaction:
            # --- Validation, read-only -----------------------------------
            for op in ops:
                if not self._exists_unlocked(op.sample):
                    raise BatchError(
                        'Unknown sample {} during draft publish'.format(
                            op.sample))

            for op in ops:
                version_value = self._ver.get(op.sample)
                if version_value is not None:
                    last_changed = int.from_bytes(version_value, ENDIAN)
                    if last_changed > created_seq:
                        raise DraftConflictError(
                            'Sample {} was successfully changed online after '
                            'draft {!r} was created (the change may have been '
                            'reverted); refusing to publish'.format(
                                op.sample, name))

            # Final-ownership check against the CURRENT online state: this
            # allows the publish batch's own swaps while rejecting barcodes
            # contended by online samples not participating in the publish.
            try:
                self._check_barcode_conflicts(ops)
            except BatchError as exc:
                raise DraftConflictError(str(exc)) from exc

            # --- Apply the whole correction in this one transaction ------
            self._ensure_registry()
            self._ensure_version_tree()
            self._ensure_publish_tree()

            changed_samples = set()
            for op in ops:
                if op.content is not MISSING:
                    old_content = self._get_unlocked(op.sample)
                    if old_content != op.content:
                        self._replace_content_unlocked(op.sample,
                                                       op.content)
                        changed_samples.add(op.sample)
            changed_samples.update(self._apply_barcode_ops(ops))
            self._commit_online_change(changed_samples)

            seq = self._mem._online_seq
            self._pub.set(name, seq.to_bytes(SAMPLE_NUMBER_BYTES, ENDIAN))
            self._mem.set_metadata(None, None)
            return seq

    # ####################### Named draft API #############################

    def create_draft(self, name: str):
        """Create a new named quality-check draft from the current state.

        The draft starts from the committed library state at this moment and
        is persisted under ``<database>.drafts/``; it can be reopened by
        name after a process restart with :meth:`open_draft`.
        """
        return self._drafts.create(name)

    def open_draft(self, name: str):
        """Reopen an existing named draft, including after a restart."""
        return self._drafts.open(name)

    def list_draft_names(self) -> list:
        """The names of all drafts known to this library, sorted."""
        return self._drafts.names()

    def draft_exists(self, name: str) -> bool:
        """Whether a draft with `name` exists."""
        return self._drafts.exists(name)

    # ###################### Commit stream subscriptions ##################

    def register_subscription(self, name: str) -> 'Subscription':
        """Register a named subscription to the online commit stream.

        The subscription receives every effective online commit *after* the
        ones already committed at registration time. Each name is an
        independent consumer with its own confirmation progress; registering
        an existing name raises :class:`SubscriptionError`, use
        :meth:`open_subscription` to resume it instead.
        """
        if self._subscriptions is None:
            raise ValueError(
                'This database does not manage subscriptions')
        return self._subscriptions.register(name)

    def open_subscription(self, name: str) -> 'Subscription':
        """Reopen a registered subscription, resuming its saved progress."""
        if self._subscriptions is None:
            raise ValueError(
                'This database does not manage subscriptions')
        return self._subscriptions.open(name)

    def subscription_exists(self, name: str) -> bool:
        """Whether a subscription with `name` is registered."""
        if self._subscriptions is None:
            return False
        return self._subscriptions.exists(name)

    def list_subscription_names(self) -> list:
        """All registered subscription names, sorted."""
        if self._subscriptions is None:
            return []
        return self._subscriptions.names()


class Snapshot:
    """A consistent read-only view of a BPlusTree and its barcode registry.

    A snapshot sees the complete barcode ownerships and sample contents as
    of the moment it was opened, including for samples that were never
    queried before, regardless of the batches committed or the checkpoints
    performed since. It stays usable until close() is called or the tree is
    closed.
    """

    __slots__ = ['_tree', '_main_root', '_b2s_root', '_s2b_root', '_wal',
                 '_wal_index', '_first_segment_id', '_closed']

    def __init__(self, tree: BPlusTree):
        if not tree._is_open:
            raise ValueError('Cannot open a snapshot on a closed tree')
        self._tree = tree
        mem = tree._mem
        with mem.write_transaction:
            self._main_root = mem._root_node_page
            self._b2s_root = mem._registry_roots['b2s']
            self._s2b_root = mem._registry_roots['s2b']
            self._wal = mem._wal
            self._wal_index = dict(mem._wal._committed_pages)
            self._first_segment_id = mem._next_segment_id
            mem._snapshots.append(self)
        self._closed = False

    def close(self):
        if self._closed:
            return
        self._closed = True
        if not self._tree._is_open:
            return
        mem = self._tree._mem
        with mem.write_transaction:
            try:
                mem._snapshots.remove(self)
            except ValueError:
                pass
            mem._gc_segments()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def get(self, key, default=None) -> bytes:
        """The content of a sample as of the snapshot open time."""
        self._check_open()
        node = self._search_leaf(key)
        try:
            record = node.get_entry(key)
        except ValueError:
            return default
        return self._value_from_record(record)

    def scan(self, barcode: str) -> Optional[tuple]:
        """The (sample, content) a barcode was registered to at open time.

        Return None if the barcode was not registered.
        """
        self._check_open()
        validate_barcode(barcode)
        owner = self._tree._b2s.get(
            barcode, root_page=self._b2s_root,
            get_node=self._get_b2s_node
        )
        if not owner:
            return None
        sample = int.from_bytes(owner, ENDIAN)
        content = self.get(sample)
        assert content is not None
        return sample, content

    def barcode_of(self, sample: int) -> Optional[str]:
        """The barcode of a sample as of the snapshot open time, or None."""
        self._check_open()
        value = self._tree._s2b.get(
            sample, root_page=self._s2b_root,
            get_node=self._get_s2b_node
        )
        if not value:
            return None
        return value.decode('ascii')

    def __contains__(self, key):
        self._check_open()
        o = object()
        return self.get(key, default=o) is not o

    def __iter__(self, slice_: Optional[slice]=None):
        return self.keys(slice_)

    def keys(self, slice_: Optional[slice]=None) -> Iterator:
        self._check_open()
        if not slice_:
            slice_ = slice(None)
        for record in self._iter_slice(slice_):
            yield record.key

    def items(self, slice_: Optional[slice]=None) -> Iterator[tuple]:
        self._check_open()
        if not slice_:
            slice_ = slice(None)
        for record in self._iter_slice(slice_):
            yield record.key, self._value_from_record(record)

    def values(self, slice_: Optional[slice]=None) -> Iterator[bytes]:
        self._check_open()
        if not slice_:
            slice_ = slice(None)
        for record in self._iter_slice(slice_):
            yield self._value_from_record(record)

    def __repr__(self):
        return '<Snapshot: {} closed={}>'.format(self._tree._filename,
                                                 self._closed)

    # ####################### Implementation ##############################

    def _check_open(self):
        if self._closed or not self._tree._is_open:
            raise ValueError('Snapshot is closed')

    def _read_page(self, page: int) -> bytes:
        """Read a page as of the snapshot open time."""
        mem = self._tree._mem
        offset = self._wal_index.get(page)
        if offset is not None:
            # Page committed in the WAL before the snapshot opened. The WAL
            # object is kept alive by the snapshot (and by its segment once
            # retired), even after the file got renamed by a checkpoint.
            return self._wal.read_at(offset,
                                     self._tree._tree_conf.page_size)
        with mem.write_transaction:
            # Serialized against checkpoints: a checkpoint publishes its
            # segment before overwriting any tree page, all under the writer
            # lock, so the page read below is race-free
            for segment_id in sorted(mem._segments):
                if segment_id < self._first_segment_id:
                    continue
                segment = mem._segments[segment_id]
                if page in segment.preimage_index:
                    return segment.read_preimage(page)
            return mem._read_page(page)

    def _get_node(self, page: int, tree_conf: TreeConf) -> Node:
        # Snapshots deliberately bypass the node cache: it may hold versions
        # newer than the snapshot open time
        data = self._read_page(page)
        return Node.from_page_data(tree_conf, data=data, page=page)

    def _get_main_node(self, page: int) -> Node:
        return self._get_node(page, self._tree._tree_conf)

    def _get_b2s_node(self, page: int) -> Node:
        return self._get_node(page, self._tree._b2s_conf)

    def _get_s2b_node(self, page: int) -> Node:
        return self._get_node(page, self._tree._s2b_conf)

    def _search_leaf(self, key) -> Node:
        node = self._get_main_node(self._main_root)
        while not isinstance(node, (LonelyRootNode, LeafNode)):
            node = self._get_main_node(descend_page(node, key))
        return node

    @property
    def _left_record_node(self) -> Node:
        node = self._get_main_node(self._main_root)
        while not isinstance(node, (LonelyRootNode, LeafNode)):
            node = self._get_main_node(node.smallest_entry.before)
        return node

    def _iter_slice(self, slice_: slice) -> Iterator[Record]:
        if slice_.step is not None:
            raise ValueError('Cannot iterate with a custom step')

        if (slice_.start is not None and slice_.stop is not None and
                slice_.start >= slice_.stop):
            raise ValueError('Cannot iterate backwards')

        if slice_.start is None:
            node = self._left_record_node
        else:
            node = self._search_leaf(slice_.start)

        while True:
            for entry in node.entries:
                if slice_.start is not None and entry.key < slice_.start:
                    continue

                if slice_.stop is not None and entry.key >= slice_.stop:
                    return

                yield entry

            if node.next_page:
                node = self._get_main_node(node.next_page)
            else:
                return

    def _value_from_record(self, record: Record) -> bytes:
        if record.value is not None:
            return record.value
        rv = bytearray()
        next_page = record.overflow_page
        while next_page is not None:
            overflow_node = self._get_main_node(next_page)
            rv.extend(overflow_node.smallest_entry.data)
            next_page = overflow_node.next_page
        return bytes(rv)
