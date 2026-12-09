"""Reopenable named quality-check drafts on top of a BPlusTree library.

A draft is an independent correction workspace:

* It starts from the committed online state at creation time, whose three
  root pages (main tree, barcode->sample, sample->barcode) are captured and
  protected from later checkpoints by persistent pre-image segments (the
  same mechanism as read snapshots, but kept on disk and reloaded after a
  process restart).
* Its own edits live in a small private delta database
  (``<db>.drafts/delta-<name>.db``): content overrides in a private main
  tree and barcode overlays in two private registry trees. Barcode overlays
  use tombstones, so releasing a baseline barcode is remembered even though
  the baseline itself stays frozen.
* Reads layer the delta over the frozen baseline, so ``get`` / ``scan`` /
  ``barcode_of`` and iteration all show exactly the draft's result.
* Publishing is one atomic online batch. Samples that the online library
  successfully modified after the draft was created (even if the value was
  later restored) are rejected through the per-sample version tree; barcode
  contention with samples not part of the publish is rejected by the usual
  final-ownership conflict check. The publish outcome is recorded in an
  in-database tree inside the same WAL commit, making repeated publish calls
  idempotent and the result recoverable after a restart.

Draft files are never copied wholesale: only the draft's own replacements
and the pre-images of pages overwritten by online merges are stored, which
keeps the extra disk footprint bounded by the actual churn.
"""
import json
import os
import re
import threading
from typing import Iterator, Optional, Tuple

from .const import ENDIAN, TreeConf
from .memory import Segment, SegmentReader
from .node import Node, LonelyRootNode, LeafNode
from .registry import (
    BatchError, MISSING, TOMBSTONE, BatchOp, RegistryTree,
    descend_page, normalize_batch, validate_barcode,
)

#: Draft manifest format version
DRAFT_FORMAT = 'bplustree-draft/1'

#: Maximum length of a draft name (also the key size of the publish tree)
DRAFT_NAME_MAX_BYTES = 64

#: A draft name is a safe file name and a safe registry key
_NAME_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$')


class DraftError(ValueError):
    """Base class for draft usage and publish failures."""


class DraftNotFound(DraftError):
    """No draft with the requested name exists."""


class DraftConflictError(DraftError, BatchError):
    """A publish cannot be merged because the online state moved on.

    Raised when a sample touched by the draft was successfully changed
    online after the draft was created (including a change that was later
    reverted), or when the merged barcodes would contend with online samples
    not participating in the publish. The whole publish is rejected and
    neither the online library nor the draft is modified.
    """


class DraftPublishResult:
    """The immutable outcome of a successful draft publish.

    ``publish_seq`` is the monotonic online transaction sequence recorded
    with the publish; ``samples`` is the sorted tuple of sample numbers that
    actually differed from the draft's creation state and were merged.
    Re-requesting publish of the same draft after a restart returns an equal
    object.
    """

    __slots__ = ['name', 'publish_seq', 'samples']

    def __init__(self, name: str, publish_seq: int, samples):
        self.name = name
        self.publish_seq = int(publish_seq)
        self.samples = tuple(int(s) for s in samples)

    def as_dict(self) -> dict:
        return {
            'draft': self.name,
            'publish_seq': self.publish_seq,
            'samples': list(self.samples),
        }

    def __eq__(self, other):
        if not isinstance(other, DraftPublishResult):
            return NotImplemented
        return (self.name == other.name and
                self.publish_seq == other.publish_seq and
                self.samples == other.samples)

    def __hash__(self):
        return hash((self.name, self.publish_seq, self.samples))

    def __repr__(self):
        return '<DraftPublishResult: draft={!r} seq={} samples={}>'.format(
            self.name, self.publish_seq, list(self.samples))


def validate_draft_name(name) -> str:
    if not isinstance(name, str):
        raise DraftError('Draft name must be a str, got {}'.format(
            type(name).__name__))
    if (not _NAME_RE.match(name) or
            len(name.encode('ascii')) > DRAFT_NAME_MAX_BYTES):
        raise DraftError(
            'Draft name {!r} is invalid: use 1..64 ASCII letters, digits, '
            '".", "_" or "-", starting with a letter or digit'.format(name))
    return name


def draft_directory(db_filename: str) -> str:
    return db_filename + '.drafts'


def manifest_path(directory: str, name: str) -> str:
    return os.path.join(directory, name + '.json')


def delta_path(directory: str, name: str) -> str:
    return os.path.join(directory, 'delta-' + name + '.db')


def atomic_write_json(path: str, payload: dict):
    """Durably write a JSON manifest via temp file + atomic rename."""
    directory = os.path.dirname(path)
    tmp_path = '{}.tmp-{}-{}'.format(
        path, os.getpid(), threading.get_ident())
    data = json.dumps(payload, sort_keys=True, separators=(',', ':')).encode(
        'utf-8')
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp_path, path)
    try:
        dir_fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except OSError:
        # Some platforms/filesystems do not support directory fsync
        pass


class Pin:
    """A persistent draft baseline pin in a FileMemory."""

    __slots__ = ['floor', 'roots']

    def __init__(self, floor: int, roots: dict):
        #: Segment ids below this were retired before the draft was created
        self.floor = floor
        #: Captured root pages of the main/b2s/s2b trees at creation
        self.roots = dict(roots)


class BaselineView:
    """Read-only view of the online library as of a draft's creation.

    Page resolution mirrors ``Snapshot``: pages protected by pre-image
    segments created at or after the pin floor are read from those segments
    (oldest matching segment wins, which yields the creation-time version);
    every other page is read from the current tree file, which still holds
    the creation version for pages no merge has overwritten yet.
    """

    __slots__ = ['_tree', '_roots', '_floor']

    def __init__(self, tree, roots: dict, floor: int):
        self._tree = tree
        self._roots = dict(roots)
        self._floor = floor

    # ########################## reads ##################################

    def get(self, key, default=None) -> bytes:
        node = self._search_leaf(key)
        try:
            record = node.get_entry(key)
        except ValueError:
            return default
        return self._value_from_record(record)

    def exists(self, key) -> bool:
        node = self._search_leaf(key)
        try:
            node.get_entry(key)
        except ValueError:
            return False
        return True

    def scan(self, barcode: str) -> Optional[Tuple[int, bytes]]:
        owner = self.owner_bytes(barcode)
        if not owner:
            return None
        sample = int.from_bytes(owner, ENDIAN)
        content = self.get(sample)
        assert content is not None
        return sample, content

    def owner_bytes(self, barcode: str) -> Optional[bytes]:
        """Raw b2s value at creation time, or None if the key is absent."""
        return self._tree._b2s.get(
            barcode, root_page=self._roots['b2s'],
            get_node=self._get_b2s_node)

    def barcode_of(self, sample: int) -> Optional[str]:
        value = self._tree._s2b.get(
            sample, root_page=self._roots['s2b'],
            get_node=self._get_s2b_node)
        if not value:
            return None
        return value.decode('ascii')

    def keys(self, slice_=None) -> Iterator:
        for record in self._iter_slice(_as_slice(slice_)):
            yield record.key

    def items(self, slice_=None) -> Iterator:
        for record in self._iter_slice(_as_slice(slice_)):
            yield record.key, self._value_from_record(record)

    # ####################### page resolution ###########################

    def _read_page(self, page: int) -> bytes:
        mem = self._tree._mem
        for segment_id in sorted(mem._segments):
            if segment_id < self._floor:
                continue
            segment = mem._segments[segment_id]
            if page in segment.preimage_index:
                return segment.read_preimage(page)
        return mem._read_page(page)

    def _get_node(self, page: int, tree_conf: TreeConf) -> Node:
        data = self._read_page(page)
        return Node.from_page_data(tree_conf, data=data, page=page)

    def _get_main_node(self, page: int):
        return self._get_node(page, self._tree._tree_conf)

    def _get_b2s_node(self, page: int):
        return self._get_node(page, self._tree._b2s_conf)

    def _get_s2b_node(self, page: int):
        return self._get_node(page, self._tree._s2b_conf)

    def _search_leaf(self, key):
        node = self._get_main_node(self._roots['main'])
        while not isinstance(node, (LonelyRootNode, LeafNode)):
            node = self._get_main_node(descend_page(node, key))
        return node

    def _iter_slice(self, slice_: slice) -> Iterator:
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

    @property
    def _left_record_node(self):
        node = self._get_main_node(self._roots['main'])
        while not isinstance(node, (LonelyRootNode, LeafNode)):
            node = self._get_main_node(node.smallest_entry.before)
        return node

    def _value_from_record(self, record) -> bytes:
        if record.value is not None:
            return record.value
        rv = bytearray()
        next_page = record.overflow_page
        while next_page is not None:
            overflow_node = self._get_main_node(next_page)
            rv.extend(overflow_node.smallest_entry.data)
            next_page = overflow_node.next_page
        return bytes(rv)


def _as_slice(slice_):
    return slice_ if slice_ is not None else slice(None)


def iter_registry_keys(registry: RegistryTree) -> Iterator[int]:
    """Yield all keys of a small registry tree in key order.

    The caller is responsible for holding the registry's read transaction.
    """
    mem = registry._mem
    conf = registry._tree_conf
    root_page = registry.root_page
    if not root_page:
        return
    node = mem.get_node(root_page, conf)
    while not isinstance(node, (LonelyRootNode, LeafNode)):
        node = mem.get_node(node.smallest_entry.before, conf)
    while True:
        for entry in node.entries:
            yield entry.key
        if node.next_page:
            node = mem.get_node(node.next_page, conf)
        else:
            return


class Draft:
    """A named, reopenable quality-check correction workspace."""

    __slots__ = [
        '_manager', '_name', '_manifest', '_delta', '_baseline', '_lock',
        '_closed', '_published_seq', '_result_samples',
    ]

    def __init__(self, manager: 'DraftManager', name: str, manifest: dict,
                 delta, baseline: BaselineView):
        self._manager = manager
        self._name = name
        self._manifest = manifest
        self._delta = delta
        self._baseline = baseline
        self._lock = threading.RLock()
        self._closed = False
        self._published_seq = manifest.get('publish_seq')
        self._result_samples = tuple(manifest.get('publish_samples') or ())

    # ########################## properties ##############################

    @property
    def name(self) -> str:
        return self._name

    @property
    def is_published(self) -> bool:
        return self._published_seq is not None

    @property
    def state(self) -> str:
        return 'published' if self.is_published else 'editing'

    @property
    def publish_result(self) -> Optional[DraftPublishResult]:
        if self._published_seq is None:
            return None
        return DraftPublishResult(
            self._name, self._published_seq, self._result_samples)

    @property
    def created_seq(self) -> int:
        return int(self._manifest.get('created_seq', 0))

    def __repr__(self):
        return '<Draft: {!r} state={}>'.format(self._name, self.state)

    def _check_open(self):
        if self._closed or not self._manager.tree._is_open:
            raise ValueError('Draft {!r} is closed'.format(self._name))

    # ########################## editing ################################

    def submit_batch(self, operations):
        """Apply a batch of content/barcode changes to this draft.

        The operation mappings and validation rules are identical to
        ``BPlusTree.submit_batch`` (unknown sample, duplicate sample,
        invalid barcode/content, final-ownership conflicts, intra-batch
        swaps), but validation and visibility are relative to this draft's
        frozen creation baseline plus its own committed edits. The whole
        batch is committed in one delta WAL transaction: a rejected or
        interrupted batch leaves the draft unchanged.
        """
        ops = normalize_batch(operations)
        self._check_open()
        with self._lock:
            # Re-check under the lock: a concurrent publish may have just
            # completed while this call was waiting
            if self._published_seq is not None:
                raise DraftError(
                    'Draft {!r} was already published and is read-only'.format(
                        self._name))
            self._validate_batch(ops)
            with self._delta._mem.write_transaction:
                self._apply_batch_unlocked(ops)

    def _validate_batch(self, ops: list):
        for op in ops:
            if not self._baseline.exists(op.sample):
                raise BatchError(
                    'Unknown sample {} for draft {!r}: it does not exist at '
                    'the draft creation state'.format(op.sample, self._name))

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
            owner_value = self._effective_b2s(barcode)
            if not owner_value:
                # Unregistered in the draft view, including a tombstone
                # written by an earlier draft edit
                continue
            owner = int.from_bytes(owner_value, ENDIAN)
            if owner == sample:
                continue
            if owner in final and final[owner] != barcode:
                # The current owner gives the barcode up within this batch,
                # which legalizes swaps and handovers
                continue
            raise BatchError(
                'Barcode {!r} is already registered to sample {} in this '
                'draft'.format(barcode, owner))

    def _effective_b2s(self, barcode: str) -> Optional[bytes]:
        with self._delta._mem.read_transaction:
            value = self._delta._b2s.get(barcode)
        if value is not None:
            return value
        return self._baseline.owner_bytes(barcode)

    def _effective_barcode_of_unlocked(self, sample: int) -> Optional[str]:
        """Current draft-view barcode; caller holds the delta write lock."""
        value = self._delta._s2b.get(sample)
        if value is not None:
            if value == TOMBSTONE:
                return None
            return value.decode('ascii')
        return self._baseline.barcode_of(sample)

    def _apply_batch_unlocked(self, ops: list):
        delta = self._delta
        if any(op.barcode is not MISSING for op in ops):
            delta._ensure_registry()

        for op in ops:
            if op.content is not MISSING:
                delta._insert_unlocked(op.sample, op.content, replace=True)

        barcode_ops = [op for op in ops if op.barcode is not MISSING]
        if not barcode_ops:
            return

        # Snapshot the previous effective bindings before writing anything,
        # so detach/handover reasoning matches the state the batch validated
        old_bindings = {
            op.sample: self._effective_barcode_of_unlocked(op.sample)
            for op in barcode_ops
        }
        desired = {op.sample: op.barcode for op in barcode_ops}

        # Sample -> its new binding in the delta s2b overlay
        for sample, new_barcode in desired.items():
            new_value = (None if new_barcode is None
                         else new_barcode.encode('ascii'))
            delta._s2b.set(sample,
                           new_value if new_value is not None else TOMBSTONE)

        # Barcode -> final owner in the delta b2s overlay, with tombstones
        # for barcodes released and not taken over inside this batch
        new_barcodes = {b for b in desired.values() if b is not None}
        for sample, new_barcode in desired.items():
            if new_barcode is not None:
                delta._b2s.set(new_barcode,
                               sample.to_bytes(8, ENDIAN))
        for sample, old_barcode in old_bindings.items():
            if old_barcode is not None and old_barcode not in new_barcodes:
                delta._b2s.set(old_barcode, TOMBSTONE)

    # ########################## reads ##################################

    def get(self, key, default=None) -> bytes:
        """The draft's content for a sample: own edit, else creation state."""
        self._check_open()
        override = self._delta.get(key)
        if override is not None:
            return override
        return self._baseline.get(key, default)

    def scan(self, barcode: str) -> Optional[Tuple[int, bytes]]:
        """Scan a barcode in the draft view.

        Returns ``(sample, exact draft content)`` or None. Draft barcode
        overlays (including unbind tombstones) take precedence over the
        frozen baseline; the returned content is always layered through the
        draft's own content edits, even for a barcode whose binding was not
        touched by the draft.
        """
        self._check_open()
        validate_barcode(barcode)
        sample = None
        with self._delta._mem.read_transaction:
            owner = self._delta._b2s.get(barcode)
            if owner is not None:
                if owner == TOMBSTONE:
                    return None
                sample = int.from_bytes(owner, ENDIAN)
        if sample is None:
            owner = self._baseline.owner_bytes(barcode)
            if not owner:
                return None
            sample = int.from_bytes(owner, ENDIAN)
        content = self.get(sample)
        assert content is not None
        return sample, content

    def barcode_of(self, sample: int) -> Optional[str]:
        """The draft's barcode for a sample, or None."""
        self._check_open()
        with self._delta._mem.read_transaction:
            value = self._delta._s2b.get(sample)
            if value is not None:
                if value == TOMBSTONE:
                    return None
                return value.decode('ascii')
        return self._baseline.barcode_of(sample)

    def __contains__(self, key):
        o = object()
        return self.get(key, default=o) is not o

    def __iter__(self, slice_: Optional[slice] = None):
        return self.keys(slice_)

    def keys(self, slice_: Optional[slice] = None) -> Iterator:
        self._check_open()
        for key, _ in self.items(slice_):
            yield key

    def items(self, slice_: Optional[slice] = None) -> Iterator:
        """Iterate all samples at draft state (baseline order + overlays)."""
        self._check_open()
        for key, baseline_value in self._baseline.items(slice_):
            override = self._delta.get(key)
            yield key, baseline_value if override is None else override

    def values(self, slice_: Optional[slice] = None) -> Iterator[bytes]:
        for _, value in self.items(slice_):
            yield value

    # ########################## publish ################################

    def publish(self) -> DraftPublishResult:
        """Merge the draft's differences into the online library.

        Returns the :class:`DraftPublishResult`. Publishing an already
        published draft returns the original result without touching the
        online library again. A failed publish raises
        :class:`DraftConflictError` (or :class:`BatchError`) and leaves both
        the online library and the draft unchanged; the draft stays editable
        so the correction can be adjusted and retried.
        """
        self._check_open()
        if self._published_seq is not None:
            return self.publish_result
        with self._lock:
            if self._published_seq is not None:
                return self.publish_result

            tree = self._manager.tree

            # Authoritative recovery: the publish outcome is committed in the
            # online database itself, so a crash between commit and manifest
            # update is reconciled here.
            existing_seq = tree.get_draft_publish_seq(self._name)
            if existing_seq is not None:
                self._published_seq = existing_seq
                affected, _ = self._build_publish_plan()
                self._result_samples = tuple(affected)
                self._write_manifest_locked()
                return self.publish_result

            affected, ops = self._build_publish_plan()
            seq = tree._commit_draft_publish(
                self._name, ops, self.created_seq)
            self._published_seq = seq
            self._result_samples = tuple(affected)
            self._write_manifest_locked()
            return self.publish_result

    def _build_publish_plan(self) -> Tuple[list, list]:
        """Compute the samples that truly differ and the batch to merge."""
        with self._delta._mem.read_transaction:
            touched = set(self._delta.keys())
            touched.update(iter_registry_keys(self._delta._s2b))

        affected = []
        ops = []
        for sample in sorted(touched):
            base_content = self._baseline.get(sample)
            if base_content is None:
                # Draft edits are only accepted for samples existing at
                # creation, so this is impossible unless the pin is corrupt
                raise DraftError(
                    'Draft {!r} references sample {} absent from its '
                    'creation baseline'.format(self._name, sample))
            override = self._delta.get(sample)
            draft_content = (base_content if override is None else override)

            with self._delta._mem.read_transaction:
                barcode_value = self._delta._s2b.get(sample)
            if barcode_value is None:
                draft_barcode = self._baseline.barcode_of(sample)
            elif barcode_value == TOMBSTONE:
                draft_barcode = None
            else:
                draft_barcode = barcode_value.decode('ascii')
            base_barcode = self._baseline.barcode_of(sample)

            content_differs = draft_content != base_content
            barcode_differs = draft_barcode != base_barcode
            if not (content_differs or barcode_differs):
                continue

            affected.append(sample)
            ops.append(BatchOp(
                sample,
                draft_barcode if barcode_differs else MISSING,
                draft_content if content_differs else MISSING,
            ))
        return affected, ops

    def _write_manifest_locked(self):
        manifest = dict(self._manifest)
        manifest.update({
            'state': 'published',
            'publish_seq': self._published_seq,
            'publish_samples': list(self._result_samples),
        })
        self._manifest = manifest
        atomic_write_json(
            manifest_path(self._manager.directory, self._name), manifest)

    def close(self):
        if self._closed:
            return
        self._closed = True
        try:
            self._delta.close()
        except Exception:  # pragma: no cover - defensive close path
            pass

    def reconcile_publish(self):
        """Recover the authoritative published state after a restart.

        The publish record lives in the online database and commits with the
        merge itself, so it is the source of truth over the manifest cache.
        """
        seq = self._manager.tree.get_draft_publish_seq(self._name)
        if seq is None:
            return
        self._published_seq = seq
        if not self._result_samples:
            try:
                affected, _ = self._build_publish_plan()
                self._result_samples = tuple(affected)
            except DraftError:
                self._result_samples = tuple(
                    self._manifest.get('publish_samples') or ())


class DraftManager:
    """Owns the named drafts of one open BPlusTree."""

    def __init__(self, tree):
        self._tree = tree
        self._directory = draft_directory(tree._filename)
        self._drafts = {}
        self._lock = threading.RLock()
        self._load()

    @property
    def tree(self):
        return self._tree

    @property
    def directory(self) -> str:
        return self._directory

    # ########################## discovery ###############################

    def names(self) -> list:
        with self._lock:
            return sorted(self._drafts)

    def exists(self, name: str) -> bool:
        validate_draft_name(name)
        with self._lock:
            return name in self._drafts or os.path.exists(
                manifest_path(self._directory, name))

    def get(self, name: str) -> Draft:
        validate_draft_name(name)
        with self._lock:
            draft = self._drafts.get(name)
        if draft is None:
            raise DraftNotFound('No draft named {!r}'.format(name))
        return draft

    def open(self, name: str) -> Draft:
        return self.get(name)

    # ########################## creation ################################

    def create(self, name: str) -> Draft:
        validate_draft_name(name)
        with self._lock:
            if name in self._drafts or os.path.exists(
                    manifest_path(self._directory, name)):
                raise DraftError(
                    'Draft {!r} already exists; open it with '
                    'tree.open_draft({!r})'.format(name, name))

            tree = self._tree
            mem = tree._mem
            # One merge point: every committed online change is now in the
            # tree file and the captured roots fully describe the baseline.
            with mem.write_transaction:
                mem.perform_checkpoint(reopen_wal=True)
                roots = {
                    'main': mem._root_node_page,
                    'b2s': mem._registry_roots['b2s'],
                    's2b': mem._registry_roots['s2b'],
                }
                floor = mem._next_segment_id
                created_seq = mem._online_seq
                conf = {
                    'page_size': tree._tree_conf.page_size,
                    'order': tree._tree_conf.order,
                    'key_size': tree._tree_conf.key_size,
                    'value_size': tree._tree_conf.value_size,
                }

                os.makedirs(self._directory, exist_ok=True)
                dpath = delta_path(self._directory, name)
                # Lazy import: tree.py imports this module at module level
                from .tree import BPlusTree
                delta = BPlusTree(
                    dpath,
                    page_size=conf['page_size'],
                    order=conf['order'],
                    key_size=conf['key_size'],
                    value_size=conf['value_size'],
                    cache_size=64,
                    _manage_drafts=False, _track_versions=False,
                )

                manifest = {
                    'format': DRAFT_FORMAT,
                    'name': name,
                    'roots': roots,
                    'floor': floor,
                    'created_seq': created_seq,
                    'delta': os.path.basename(dpath),
                    'conf': conf,
                    'state': 'editing',
                }
                atomic_write_json(manifest_path(self._directory, name),
                                  manifest)

                pin = Pin(floor=floor, roots=roots)
                mem._pins[name] = pin
                baseline = BaselineView(tree, roots, floor)
                draft = Draft(self, name, manifest, delta, baseline)
                self._drafts[name] = draft
                return draft

    # ########################## recovery ################################

    def _load(self):
        """Load every persisted draft and adopt its pin segments."""
        if not os.path.isdir(self._directory):
            # No draft store yet: reclaim segment files left by dead
            # snapshot-only sessions, matching the historical open behavior.
            self._delete_orphan_segments(protected_min=None)
            return

        mem = self._tree._mem
        for fname in sorted(os.listdir(self._directory)):
            if not fname.endswith('.json'):
                continue
            name = fname[:-len('.json')]
            mpath = os.path.join(self._directory, fname)
            try:
                with open(mpath, 'r', encoding='utf-8') as f:
                    manifest = json.load(f)
            except (OSError, ValueError):
                # A torn manifest (crash during the atomic rename window is
                # impossible because rename is atomic; a corrupt file is not
                # a usable draft) is skipped rather than blocking the tree.
                continue
            if (manifest.get('format') != DRAFT_FORMAT or
                    manifest.get('name') != name):
                continue

            conf = manifest.get('conf', {})
            tree_conf = self._tree._tree_conf
            from .tree import BPlusTree
            delta = BPlusTree(
                os.path.join(self._directory, manifest['delta']),
                page_size=conf.get('page_size', tree_conf.page_size),
                order=conf.get('order', tree_conf.order),
                key_size=conf.get('key_size', tree_conf.key_size),
                value_size=conf.get('value_size', tree_conf.value_size),
                cache_size=64,
                _manage_drafts=False, _track_versions=False,
            )
            roots = manifest['roots']
            floor = int(manifest.get('floor', 0))
            mem._pins[name] = Pin(floor=floor, roots=roots)
            baseline = BaselineView(self._tree, roots, floor)
            draft = Draft(self, name, manifest, delta, baseline)
            self._drafts[name] = draft

        protected_min = min((pin.floor for pin in mem._pins.values()),
                            default=None)
        # Adopt persistent segments first so publish reconciliation (which
        # recomputes the diff against the frozen baseline) can read pin pages.
        self._adopt_segments(protected_min)
        for draft in self._drafts.values():
            draft.reconcile_publish()

    def _adopt_segments(self, protected_min: Optional[int]):
        """Register persistent segment files left by previous processes."""
        import glob
        mem = self._tree._mem
        pattern = self._tree._filename + '-wal.seg-*'
        for path in sorted(glob.glob(pattern)):
            suffix = path.rsplit('.seg-', 1)
            if len(suffix) != 2 or not suffix[1].isdigit():
                continue
            segment_id = int(suffix[1])
            if protected_min is not None and segment_id < protected_min:
                # Retired before the earliest surviving draft's floor: only
                # dead snapshots could need it, and they are gone.
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass
                continue
            reader = SegmentReader(path, mem._tree_conf.page_size)
            try:
                preimage_index = reader.scan_preimages()
            except Exception:
                reader._close()
                raise
            mem._segments[segment_id] = Segment(
                segment_id, path, reader, preimage_index)
            mem._next_segment_id = max(mem._next_segment_id,
                                       segment_id + 1)

    def _delete_orphan_segments(self, protected_min: Optional[int]):
        import glob
        for path in glob.glob(self._tree._filename + '-wal.seg-*'):
            suffix = path.rsplit('.seg-', 1)
            if len(suffix) != 2 or not suffix[1].isdigit():
                continue
            segment_id = int(suffix[1])
            if protected_min is not None and segment_id < protected_min:
                continue
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass

    def close_all(self):
        with self._lock:
            for draft in list(self._drafts.values()):
                draft.close()
