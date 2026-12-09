"""Persistent named subscriptions to the online commit stream.

Two independent consumers (for instance the reporting and the archiving
program) each register a *named* subscription and then pull the online
commits they have not confirmed yet:

* registration starts the stream **after** every commit already visible at
  registration time; reopening a subscription of the same name resumes its
  own progress, independently of every other subscription,
* every pull returns up to ``max_records`` complete commits in online commit
  order, starting just after the subscription's last confirmed position,
* each commit carries a position stable across checkpoints and restarts, the
  samples actually created or modified by the commit, their exact content
  bytes after the commit and their barcode (or an explicit "no barcode"),
* pulling never advances progress: progress only moves through
  :meth:`Subscription.acknowledge`, which is cumulative, never goes
  backwards and rejects positions that do not exist yet.

Storage
-------

Two small registry trees live inside the same file and the same WAL as the
main tree, so subscription metadata and the online changes commit or roll
back together:

* ``evi`` maps the monotonic commit sequence to the first page of an event
  payload chain. The payload records the affected samples with their
  post-commit content and barcode; chains use raw pages of their own format
  because values can be far larger than a tree record,
* ``csub`` maps a subscription name to the sequence at registration and the
  last confirmed sequence.

Confirmed event chains are reclaimed into the page freelist, which keeps the
history footprint bounded by the bytes the slowest subscription is lagging
behind, rather than by the total bytes ever written.
"""
import re
import threading
from typing import Iterator, List, Optional

from .const import ENDIAN, PAGE_REFERENCE_BYTES
from .entry import Record
from .node import LonelyRootNode, LeafNode
from .registry import (
    TOMBSTONE, RegistryTree, SAMPLE_NUMBER_BYTES, small_tree_conf,
)
from .serializer import IntSerializer, StrSerializer

#: Maximum length of a subscription name
SUBSCRIPTION_NAME_MAX_BYTES = 64

#: A subscription name is a safe file name and a safe registry key
_NAME_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$')

#: Format marker of an event payload chain
_EVENT_MAGIC = b'BPT-EVT1'

#: Raw page type of an event payload chain (node types 1..6 are taken)
CHAIN_PAGE_TYPE = 7

#: Bytes kept at the start of every chain page: page type + next page
CHAIN_HEADER_LENGTH = 1 + PAGE_REFERENCE_BYTES

#: Extra bytes kept on the first chain page: full payload length (u64)
CHAIN_HEAD_LENGTH = CHAIN_HEADER_LENGTH + 8


class SubscriptionError(ValueError):
    """A subscription was used incorrectly (bad name, position, ...)."""


class SubscriptionNotFound(SubscriptionError):
    """No subscription with the requested name exists."""


def validate_subscription_name(name) -> str:
    if not isinstance(name, str):
        raise SubscriptionError(
            'Subscription name must be a str, got {}'.format(
                type(name).__name__))
    if (not _NAME_RE.match(name) or
            len(name.encode('ascii')) > SUBSCRIPTION_NAME_MAX_BYTES):
        raise SubscriptionError(
            'Subscription name {!r} is invalid: use 1..64 ASCII letters, '
            'digits, ".", "_" or "-", starting with a letter or a '
            'digit'.format(name))
    return name


class CommitRecord:
    """One online commit delivered to a subscription.

    ``position`` is the monotonic, restart-stable commit sequence;
    ``changes`` is a tuple of :class:`SampleChange` describing every sample
    the commit created or actually modified, with its exact post-commit
    content and barcode (``None`` when unbound).
    """

    __slots__ = ['position', 'changes']

    def __init__(self, position: int, changes: tuple):
        self.position = int(position)
        self.changes = tuple(changes)

    @property
    def samples(self) -> tuple:
        """The sample numbers carried by this commit, in ascending order."""
        return tuple(change.sample for change in self.changes)

    def as_dict(self) -> dict:
        return {
            'position': self.position,
            'changes': [change.as_dict() for change in self.changes],
        }

    def __eq__(self, other):
        if not isinstance(other, CommitRecord):
            return NotImplemented
        return (self.position == other.position and
                self.changes == other.changes)

    def __repr__(self):
        return '<CommitRecord: position={} samples={}>'.format(
            self.position, list(self.samples))


class SampleChange:
    """The post-commit state of one sample inside a :class:`CommitRecord`."""

    __slots__ = ['sample', 'content', 'barcode']

    def __init__(self, sample: int, content: bytes, barcode: Optional[str]):
        self.sample = int(sample)
        self.content = bytes(content)
        self.barcode = barcode

    def as_dict(self) -> dict:
        return {
            'sample': self.sample,
            'content': self.content,
            'barcode': self.barcode,
        }

    def __eq__(self, other):
        if not isinstance(other, SampleChange):
            return NotImplemented
        return (self.sample == other.sample and
                self.content == other.content and
                self.barcode == other.barcode)

    def __repr__(self):
        return '<SampleChange: sample={} barcode={!r} {} bytes>'.format(
            self.sample, self.barcode, len(self.content))


# ####################### Event payload serialization #######################

def encode_event(changed_samples, tree) -> bytes:
    """Build the payload describing one committed online transaction.

    Every affected sample is stored with the exact content and barcode it has
    after the commit. The caller already holds the write transaction.
    """
    parts = [_EVENT_MAGIC]
    for sample in sorted(changed_samples):
        content = tree._get_unlocked(sample)
        assert content is not None, 'event for a sample that does not exist'
        barcode_value = tree._s2b.get(sample)
        if not barcode_value or barcode_value == TOMBSTONE:
            barcode = b''
        else:
            barcode = barcode_value
        parts.append(sample.to_bytes(SAMPLE_NUMBER_BYTES, ENDIAN))
        parts.append(len(content).to_bytes(4, ENDIAN))
        parts.append(content)
        parts.append(len(barcode).to_bytes(1, ENDIAN))
        parts.append(barcode)
    return b''.join(parts)


def decode_event(payload: bytes) -> tuple:
    """Parse an event payload back into a tuple of :class:`SampleChange`."""
    if not payload.startswith(_EVENT_MAGIC):
        raise SubscriptionError('Corrupt event payload: bad format marker')
    offset = len(_EVENT_MAGIC)
    changes = []
    while offset < len(payload):
        end_sample = offset + SAMPLE_NUMBER_BYTES
        sample = int.from_bytes(payload[offset:end_sample], ENDIAN)
        end_content_len = end_sample + 4
        content_len = int.from_bytes(
            payload[end_sample:end_content_len], ENDIAN)
        end_content = end_content_len + content_len
        if end_content > len(payload):
            raise SubscriptionError('Corrupt event payload: truncated content')
        content = payload[end_content_len:end_content]
        barcode_len = payload[end_content]
        end_barcode = end_content + 1 + barcode_len
        if end_barcode > len(payload):
            raise SubscriptionError('Corrupt event payload: truncated barcode')
        barcode_bytes = payload[end_content + 1:end_barcode]
        barcode = barcode_bytes.decode('ascii') if barcode_bytes else None
        changes.append(SampleChange(sample, content, barcode))
        offset = end_barcode
    return tuple(changes)


# ########################## Raw chain storage ##############################

def _chain_page_capacity(page_size: int, first_page: bool) -> int:
    if first_page:
        return page_size - CHAIN_HEAD_LENGTH
    return page_size - CHAIN_HEADER_LENGTH


def write_chain(mem, payload: bytes) -> int:
    """Persist ``payload`` on a chain of raw pages and return its first page.

    The pages carry their own small header (type marker, next page and, on
    the head page, the total payload length) instead of a node header, so
    they are written and read as raw bytes. All pages go through the WAL and
    therefore commit or roll back together with the surrounding transaction.
    """
    page_size = mem._tree_conf.page_size
    pages = []
    remaining = len(payload)
    first_capacity = _chain_page_capacity(page_size, True)
    if remaining <= first_capacity:
        pages.append((remaining, True))
    else:
        pages.append((first_capacity, True))
        remaining -= first_capacity
        other_capacity = _chain_page_capacity(page_size, False)
        while remaining > 0:
            take = min(remaining, other_capacity)
            pages.append((take, False))
            remaining -= take

    first_page = mem.next_available_page
    chain_pages = [first_page]
    for _ in pages[1:]:
        chain_pages.append(mem.next_available_page)

    offset = 0
    for index, (take, is_head) in enumerate(pages):
        page = chain_pages[index]
        if index + 1 < len(chain_pages):
            next_page = chain_pages[index + 1]
        else:
            next_page = 0
        header = bytes([CHAIN_PAGE_TYPE])
        header += next_page.to_bytes(PAGE_REFERENCE_BYTES, ENDIAN)
        if is_head:
            header += len(payload).to_bytes(8, ENDIAN)
        body = payload[offset:offset + take]
        offset += take
        data = header + body
        assert len(data) <= page_size
        data += bytes(page_size - len(data))
        mem.set_raw_page(page, data)
    return first_page


def read_chain(mem, first_page: int) -> bytes:
    """Read back a payload written by :func:`write_chain`."""
    page = first_page
    head = mem.get_raw_page(page)
    if head[0] != CHAIN_PAGE_TYPE:
        raise SubscriptionError(
            'Event chain page {} has an unexpected page type'.format(page))
    payload_len = int.from_bytes(
        head[CHAIN_HEADER_LENGTH:CHAIN_HEAD_LENGTH], ENDIAN)
    pieces = [head[CHAIN_HEAD_LENGTH:]]
    next_page = int.from_bytes(head[1:CHAIN_HEADER_LENGTH], ENDIAN)
    while next_page:
        page = next_page
        data = mem.get_raw_page(page)
        if data[0] != CHAIN_PAGE_TYPE:
            raise SubscriptionError(
                'Event chain page {} has an unexpected page type'.format(page))
        next_page = int.from_bytes(data[1:CHAIN_HEADER_LENGTH], ENDIAN)
        pieces.append(data[CHAIN_HEADER_LENGTH:])
    payload = b''.join(pieces)
    return payload[:payload_len]


def free_chain(mem, first_page: int):
    """Return every page of an event chain to the freelist."""
    page = first_page
    while page:
        data = mem.get_raw_page(page)
        next_page = int.from_bytes(data[1:CHAIN_HEADER_LENGTH], ENDIAN)
        mem.del_raw_page(page)
        page = next_page


def _iter_registry(registry: RegistryTree) -> Iterator[tuple]:
    """Yield every ``(key, value)`` of a small registry tree in key order."""
    mem = registry._mem
    conf = registry._tree_conf
    root_page = registry.root_page
    if not root_page:
        return
    node = mem.get_node(root_page, conf)
    while not isinstance(node, (LonelyRootNode, LeafNode)):
        node = mem.get_node(node.smallest_entry.before, conf)
    while True:
        entry: Record
        for entry in node.entries:
            yield entry.key, entry.value
        if node.next_page:
            node = mem.get_node(node.next_page, conf)
        else:
            return


class Subscription:
    """A named, reopenable position in the online commit stream.

    Instances are lightweight handles; the durable state (registration and
    confirmation positions) lives in the database, so reopening a tree and
    asking for the same name yields a subscription with the same progress.
    """

    __slots__ = ['_manager', '_name', '_lock']

    def __init__(self, manager: 'SubscriptionManager', name: str):
        self._manager = manager
        self._name = name
        self._lock = threading.RLock()

    @property
    def name(self) -> str:
        return self._name

    @property
    def position(self) -> int:
        """The last confirmed commit position (0: nothing confirmed yet)."""
        return self._manager.get_state(self._name)[1]

    @property
    def registered_after(self) -> int:
        """The commit position already visible when this name registered."""
        return self._manager.get_state(self._name)[0]

    def pull(self, max_records: int=100) -> List[CommitRecord]:
        """Return up to ``max_records`` unconfirmed commits, oldest first.

        Pulling never advances the subscription: call
        :meth:`acknowledge` once the returned commits have been processed.
        """
        if not isinstance(max_records, int) or isinstance(max_records, bool):
            raise ValueError('max_records must be an int')
        if max_records <= 0:
            raise ValueError('max_records must be strictly positive')
        with self._lock:
            return self._manager.pull(self._name, max_records)

    def acknowledge(self, position: int) -> int:
        """Confirm every commit up to and including ``position``.

        Repeated acknowledgements and acknowledgements of an earlier position
        keep the stored progress unchanged; a position that has never been
        committed raises :class:`SubscriptionError`. Returns the resulting
        confirmed position.
        """
        if not isinstance(position, int) or isinstance(position, bool):
            raise ValueError('position must be an int')
        if position <= 0:
            raise SubscriptionError(
                'Acknowledged position must be strictly positive')
        with self._lock:
            return self._manager.acknowledge(self._name, position)

    def close(self):
        """Subscriptions need no explicit close; kept for API symmetry."""

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def __repr__(self):
        return '<Subscription: {!r} position={}>'.format(
            self._name, self.position)


class SubscriptionManager:
    """Owns the named subscriptions of one open :class:`BPlusTree`."""

    def __init__(self, tree):
        self._tree = tree
        mem = tree._mem
        page_size = tree._tree_conf.page_size
        order = tree._tree_conf.order
        # Event index: commit sequence (u64) -> first chain page (u32)
        self._evi_conf = small_tree_conf(
            page_size, order, SAMPLE_NUMBER_BYTES, PAGE_REFERENCE_BYTES,
            IntSerializer())
        # Subscription state: name -> (registration seq, confirmed seq)
        self._csub_conf = small_tree_conf(
            page_size, order, SUBSCRIPTION_NAME_MAX_BYTES,
            2 * SAMPLE_NUMBER_BYTES, StrSerializer())
        self._evi = RegistryTree(mem, self._evi_conf, 'evi')
        self._csub = RegistryTree(mem, self._csub_conf, 'csub')
        self._lock = threading.RLock()

    @property
    def tree(self):
        return self._tree

    # ############################# state #################################

    def _ensure_state_tree(self):
        if not self._tree._mem._registry_roots['csub']:
            self._csub.initialize()

    def get_state(self, name: str) -> tuple:
        mem = self._tree._mem
        with mem.read_transaction:
            value = self._csub.get(name)
        if value is None:
            raise SubscriptionNotFound(
                'No subscription named {!r}'.format(name))
        return (int.from_bytes(value[0:8], ENDIAN),
                int.from_bytes(value[8:16], ENDIAN))

    def names(self) -> list:
        """All registered subscription names, sorted."""
        with self._lock:
            with self._tree._mem.read_transaction:
                return sorted(key for key, _ in _iter_registry(self._csub))

    def exists(self, name: str) -> bool:
        validate_subscription_name(name)
        try:
            self.get_state(name)
        except SubscriptionNotFound:
            return False
        return True

    # ####################### registration / opening ######################

    def register(self, name: str) -> Subscription:
        """Register a new subscription starting after the current commits.

        Re-registering an existing name is an error; use :meth:`open` to
        resume it.
        """
        validate_subscription_name(name)
        mem = self._tree._mem
        with self._lock:
            with mem.write_transaction:
                if self._csub.get(name) is not None:
                    raise SubscriptionError(
                        'Subscription {!r} already exists; reopen it with '
                        'open_subscription({!r})'.format(name, name))
                self._ensure_state_tree()
                current_seq = mem._online_seq
                value = (current_seq.to_bytes(8, ENDIAN) +
                         (0).to_bytes(8, ENDIAN))
                self._csub.set(name, value)
                mem.set_metadata(None, None)
            return Subscription(self, name)

    def open(self, name: str) -> Subscription:
        """Reopen a registered subscription and resume its progress."""
        validate_subscription_name(name)
        self.get_state(name)
        return Subscription(self, name)

    # ######################## event recording (writer) ###################

    def record_event(self, position: int, changed_samples):
        """Persist the event of the just-committed online transaction.

        Must be called inside the enclosing write transaction, after the
        online sequence has been advanced to ``position`` and while the
        post-commit sample states are visible. A no-op when no subscription
        exists, so a library without subscribers pays no storage cost.
        """
        if not self._tree._mem._registry_roots['csub']:
            return
        # No subscription rows means no live subscriber; recording an event
        # would only allocate payload pages nobody can ever confirm.
        has_subscription = any(True for _ in _iter_registry(self._csub))
        if not has_subscription:
            return
        if not self._tree._mem._registry_roots['evi']:
            self._evi.initialize()
        payload = encode_event(changed_samples, self._tree)
        first_page = write_chain(self._tree._mem, payload)
        self._evi.set(position,
                      first_page.to_bytes(PAGE_REFERENCE_BYTES, ENDIAN))

    # ############################## pulls ################################

    def pull(self, name: str, max_records: int) -> List[CommitRecord]:
        mem = self._tree._mem
        with mem.read_transaction:
            state = self._csub.get(name)
            if state is None:
                raise SubscriptionNotFound(
                    'No subscription named {!r}'.format(name))
            confirmed = int.from_bytes(state[8:16], ENDIAN)
            records = []
            for position, value in _iter_registry(self._evi):
                if position <= confirmed:
                    continue
                if value == TOMBSTONE:
                    # Reclaimed after every subscription confirmed it; the
                    # subscription's confirmed position must already be past
                    # it, so skipping is only defensive.
                    continue
                first_page = int.from_bytes(value, ENDIAN)
                payload = read_chain(mem, first_page)
                records.append(
                    CommitRecord(position, decode_event(payload)))
                if len(records) >= max_records:
                    break
            return records

    # ########################### acknowledgements ########################

    def acknowledge(self, name: str, position: int) -> int:
        mem = self._tree._mem
        with self._lock:
            with mem.write_transaction:
                state = self._csub.get(name)
                if state is None:
                    raise SubscriptionNotFound(
                        'No subscription named {!r}'.format(name))
                registered_at = int.from_bytes(state[0:8], ENDIAN)
                confirmed = int.from_bytes(state[8:16], ENDIAN)
                if position > mem._online_seq:
                    raise SubscriptionError(
                        'Cannot acknowledge position {}: only {} commits '
                        'have been published'.format(
                            position, mem._online_seq))
                if position < confirmed:
                    # Acknowledgements are cumulative and never go backwards
                    return confirmed
                if position == confirmed:
                    return confirmed
                if position <= registered_at:
                    # The commit predates registration and cannot be named,
                    # so nothing changes for this subscription.
                    return confirmed
                new_state = (registered_at.to_bytes(8, ENDIAN) +
                             position.to_bytes(8, ENDIAN))
                self._csub.set(name, new_state)
                mem.set_metadata(None, None)
                self._gc_events()
                return position

    def _gc_events(self):
        """Reclaim event chains every subscription has confirmed.

        Runs inside the acknowledgement write transaction, so chain pages,
        event-index tombstones and the new subscription positions all commit
        or roll back together.
        """
        if not self._tree._mem._registry_roots['evi']:
            return
        watermarks = []
        for _, state in _iter_registry(self._csub):
            watermarks.append(int.from_bytes(state[8:16], ENDIAN))
        cutoff = min(watermarks) if watermarks else self._tree._mem._online_seq
        if cutoff <= 0:
            return
        mem = self._tree._mem
        stale = [(position, value)
                 for position, value in _iter_registry(self._evi)
                 if position <= cutoff and value != TOMBSTONE]
        for position, value in stale:
            first_page = int.from_bytes(value, ENDIAN)
            free_chain(mem, first_page)
            # No physical deletion in the B+tree: the tombstone keeps the
            # sequence key while releasing the payload pages.
            self._evi.set(position, TOMBSTONE)
