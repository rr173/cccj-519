"""Persistent barcode registry on top of a shared FileMemory.

The registry is made of two small B+trees living inside the same file (and
the same WAL) as the main tree:

- ``b2s`` maps a barcode (case-sensitive ASCII string) to the sample number
  it is currently registered to,
- ``s2b`` maps a sample number to its current barcode.

Both directions are kept in sync within the same write transaction, so they
are committed, checkpointed and recovered together with the sample contents.

Unbinding does not delete keys (the B+tree has no deletion), it writes an
empty tombstone value instead. Trees that never existed have a root page of
0 in the metadata, which is how databases created before the registry
existed are detected: their samples are simply all unregistered.
"""
from collections.abc import Mapping

from . import utils
from .const import (
    ENDIAN, PAGE_REFERENCE_BYTES, USED_KEY_LENGTH_BYTES,
    USED_VALUE_LENGTH_BYTES, TreeConf
)
from .entry import Record, Reference
from .node import (
    Node, LonelyRootNode, RootNode, InternalNode, LeafNode
)
from .serializer import IntSerializer, StrSerializer

#: Maximum size of a barcode in bytes
BARCODE_MAX_BYTES = 64

#: Registry value meaning "no binding"
TOMBSTONE = b''

#: Sample numbers are stored on 8 bytes in the registry
SAMPLE_NUMBER_BYTES = 8

#: Sentinel for "key not present in the operation mapping"
MISSING = object()


class BatchError(ValueError):
    """A batch of operations was rejected, nothing was modified."""


def validate_barcode(barcode) -> bytes:
    """Validate a barcode and return its ASCII bytes.

    Barcodes are non-empty, case-sensitive ASCII strings of at most
    BARCODE_MAX_BYTES bytes.
    """
    if not isinstance(barcode, str):
        raise ValueError(
            'Barcode must be a str, got {}'.format(type(barcode).__name__))
    if not barcode:
        raise ValueError('Barcode must not be empty')
    if not barcode.isascii():
        raise ValueError('Barcode must contain only ASCII characters')
    rv = barcode.encode('ascii')
    if len(rv) > BARCODE_MAX_BYTES:
        raise ValueError(
            'Barcode is longer than {} bytes'.format(BARCODE_MAX_BYTES))
    return rv


def registry_tree_confs(page_size: int, order: int) -> tuple:
    """Build the TreeConfs of the two registry trees.

    The order is clamped so that a full node always fits within a page,
    whatever order the main tree uses.
    """
    b2s_record_len = (2 + BARCODE_MAX_BYTES + 2 + SAMPLE_NUMBER_BYTES +
                      PAGE_REFERENCE_BYTES)
    b2s_ref_len = 2 * PAGE_REFERENCE_BYTES + 2 + BARCODE_MAX_BYTES
    s2b_record_len = (2 + SAMPLE_NUMBER_BYTES + 2 + BARCODE_MAX_BYTES +
                      PAGE_REFERENCE_BYTES)
    s2b_ref_len = 2 * PAGE_REFERENCE_BYTES + 2 + SAMPLE_NUMBER_BYTES

    max_payload = page_size - 4 - PAGE_REFERENCE_BYTES
    if max_payload < 2 * max(b2s_record_len, s2b_record_len):
        raise ValueError(
            'page_size {} is too small for the barcode registry, need at '
            'least {}'.format(page_size,
                              2 * max(b2s_record_len, s2b_record_len) + 4 +
                              PAGE_REFERENCE_BYTES))

    def safe_order(record_len, ref_len):
        return max(3, min(order,
                          max_payload // record_len + 1,
                          max_payload // ref_len + 1))

    b2s_conf = TreeConf(page_size, safe_order(b2s_record_len, b2s_ref_len),
                        BARCODE_MAX_BYTES, SAMPLE_NUMBER_BYTES,
                        StrSerializer())
    s2b_conf = TreeConf(page_size, safe_order(s2b_record_len, s2b_ref_len),
                        SAMPLE_NUMBER_BYTES, BARCODE_MAX_BYTES,
                        IntSerializer())
    return b2s_conf, s2b_conf


def small_tree_conf(page_size: int, order: int, key_size: int,
                    value_size: int, serializer) -> TreeConf:
    """Build a TreeConf for a small key/value subtree sharing a FileMemory.

    The order is clamped so that full records and references always fit in
    a page, mirroring :func:`registry_tree_confs` for the version and
    draft-publish trees.
    """
    record_len = (
        USED_KEY_LENGTH_BYTES + key_size +
        USED_VALUE_LENGTH_BYTES + value_size + PAGE_REFERENCE_BYTES
    )
    ref_len = 2 * PAGE_REFERENCE_BYTES + USED_KEY_LENGTH_BYTES + key_size
    max_payload = page_size - 4 - PAGE_REFERENCE_BYTES

    def safe_order(record_length, ref_length):
        return max(3, min(order,
                          max_payload // record_length + 1,
                          max_payload // ref_length + 1))

    return TreeConf(page_size,
                    safe_order(record_len, ref_len),
                    key_size, value_size, serializer)


def descend_page(node: Node, key) -> int:
    """The child page to follow when looking for key below an inner node."""
    if key < node.smallest_key:
        return node.smallest_entry.before
    if node.biggest_key <= key:
        return node.biggest_entry.after
    for ref_a, ref_b in utils.pairwise(node.entries):
        if ref_a.key <= key < ref_b.key:
            return ref_a.after
    raise AssertionError('No child page for key {}'.format(key))


class RegistryTree:
    """A small B+tree stored inside a shared FileMemory.

    Only what the barcode registry needs: point lookups and insert-or-replace
    of small values that always fit in a leaf record (no overflow pages, no
    deletion). Instances of different registry trees share the FileMemory of
    the main tree, so their pages participate in the same transactions, WAL
    and checkpoints.
    """

    __slots__ = ['_mem', '_tree_conf', '_slot']

    def __init__(self, mem, tree_conf: TreeConf, slot: str):
        self._mem = mem
        self._tree_conf = tree_conf
        self._slot = slot

    @property
    def root_page(self) -> int:
        return self._mem._registry_roots[self._slot]

    def initialize(self):
        """Create the empty tree. Must be called inside a write transaction."""
        node = LonelyRootNode(self._tree_conf,
                              page=self._mem.next_available_page)
        self._mem.set_node(node)
        self._mem._registry_roots[self._slot] = node.page
        self._mem.set_metadata(None, None)

    def get(self, key, root_page: int=None, get_node=None):
        """The value stored for key, or None. Tombstones read as b''.

        `root_page` and `get_node` default to the current state of the tree;
        snapshots pass their own to read the tree as of their open time.
        """
        if root_page is None:
            root_page = self.root_page
        if not root_page:
            return None
        if get_node is None:
            get_node = self._get_node
        node = get_node(root_page)
        while not isinstance(node, (LonelyRootNode, LeafNode)):
            node = get_node(descend_page(node, key))
        try:
            record = node.get_entry(key)
        except ValueError:
            return None
        return record.value

    def set(self, key, value: bytes):
        """Insert or replace a key.

        Must be called inside a write transaction.
        """
        assert len(value) <= self._tree_conf.value_size
        node = self._search(key, self._get_node(self.root_page))

        try:
            record = node.get_entry(key)
        except ValueError:
            pass
        else:
            record.value = value
            self._mem.set_node(node)
            return

        record = Record(self._tree_conf, key, value=value)
        if node.can_add_entry:
            node.insert_entry(record)
            self._mem.set_node(node)
        else:
            node.insert_entry(record)
            self._split_leaf(node)

    # ####################### Implementation ##############################

    def _get_node(self, page: int):
        return self._mem.get_node(page, self._tree_conf)

    def _search(self, key, node) -> Node:
        if isinstance(node, (LonelyRootNode, LeafNode)):
            return node
        child_node = self._get_node(descend_page(node, key))
        child_node.parent = node
        return self._search(key, child_node)

    def _split_leaf(self, old_node: Node):
        parent = old_node.parent
        new_node = LeafNode(self._tree_conf,
                            page=self._mem.next_available_page,
                            next_page=old_node.next_page)
        new_node.entries = old_node.split_entries()
        ref = Reference(self._tree_conf, new_node.smallest_key,
                        old_node.page, new_node.page)

        if isinstance(old_node, LonelyRootNode):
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
        new_node = InternalNode(self._tree_conf,
                                page=self._mem.next_available_page)
        new_node.entries = old_node.split_entries()

        ref = new_node.pop_smallest()
        ref.before = old_node.page
        ref.after = new_node.page

        if isinstance(old_node, RootNode):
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
        new_root = RootNode(self._tree_conf,
                            page=self._mem.next_available_page)
        new_root.insert_entry(reference)
        self._mem._registry_roots[self._slot] = new_root.page
        self._mem.set_metadata(None, None)
        self._mem.set_node(new_root)

    def __repr__(self):
        return '<RegistryTree: {} root={}>'.format(self._slot, self.root_page)


class BatchOp:
    """One normalized operation of a submitted batch."""

    __slots__ = ['sample', 'barcode', 'content']

    def __init__(self, sample: int, barcode, content):
        #: Sample number the operation applies to
        self.sample = sample
        #: MISSING: keep current binding, None: unbind, str: bind barcode
        self.barcode = barcode
        #: MISSING: keep current content, bytes: replace content
        self.content = content

    def __repr__(self):
        return '<BatchOp: sample={} barcode={} content={}>'.format(
            self.sample,
            self.barcode if self.barcode is not MISSING else '<keep>',
            '<replace>' if self.content is not MISSING else '<keep>'
        )


def normalize_batch(operations) -> list:
    """Validate the shape of a batch and normalize it into BatchOps.

    Raises BatchError: the whole batch is rejected, nothing was modified.
    """
    try:
        operations = list(operations)
    except TypeError:
        raise BatchError('A batch must be an iterable of operation mappings')

    ops = list()
    seen = set()
    for raw in operations:
        if not isinstance(raw, Mapping):
            raise BatchError(
                'Each operation must be a mapping, got {}'.format(
                    type(raw).__name__))
        unknown_keys = set(raw) - {'sample', 'barcode', 'content'}
        if unknown_keys:
            raise BatchError(
                'Unknown operation keys: {}'.format(sorted(unknown_keys)))
        if 'sample' not in raw:
            raise BatchError('Each operation must carry a "sample" key')

        sample = raw['sample']
        if not isinstance(sample, int) or isinstance(sample, bool):
            raise BatchError(
                'Sample number must be an int, got {!r}'.format(sample))
        if not 0 <= sample < 1 << (8 * SAMPLE_NUMBER_BYTES):
            raise BatchError(
                'Sample number {} is out of range'.format(sample))
        if sample in seen:
            raise BatchError(
                'Sample {} appears more than once in the batch'.format(
                    sample))
        seen.add(sample)

        barcode = raw.get('barcode', MISSING)
        if barcode is not MISSING and barcode is not None:
            try:
                validate_barcode(barcode)
            except ValueError as exc:
                raise BatchError(str(exc))

        content = raw.get('content', MISSING)
        if content is not MISSING and not isinstance(content, bytes):
            raise BatchError(
                'Content must be bytes, got {}'.format(
                    type(content).__name__))

        ops.append(BatchOp(sample, barcode, content))

    return ops
