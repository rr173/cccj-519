import enum
import glob
import io
from logging import getLogger
import os
import platform
import threading
from typing import Dict, Optional, Tuple, Union

import cachetools
import rwlock

from .node import Node, FreelistNode
from .const import (
    ENDIAN, PAGE_REFERENCE_BYTES, OTHERS_BYTES, TreeConf, FRAME_TYPE_BYTES
)

logger = getLogger(__name__)


#: Magic prefix of the backup identity marker stored at the tail of the
#: metadata page. The marker records which logical backup state the file
#: currently holds so the disaster-recovery routines can refuse an
#: increment built on a different full backup.
BACKUP_MARKER_MAGIC = b'BPT-BKP1'
BACKUP_MARKER_ID_BYTES = 16
BACKUP_MARKER_LENGTH = len(BACKUP_MARKER_MAGIC) + BACKUP_MARKER_ID_BYTES


def encode_backup_marker(backup_id: bytes) -> bytes:
    """Serialize the backup identity marker written at the page tail."""
    if len(backup_id) != BACKUP_MARKER_ID_BYTES:
        raise ValueError('Backup id must be {} bytes'.format(
            BACKUP_MARKER_ID_BYTES))
    return BACKUP_MARKER_MAGIC + backup_id


def parse_backup_marker(data) -> Optional[bytes]:
    """Return the backup id carried by a metadata page, or None.

    Databases that have never been restored have a zeroed marker region.
    """
    region = bytes(data[-BACKUP_MARKER_LENGTH:])
    if not region.startswith(BACKUP_MARKER_MAGIC):
        return None
    return region[len(BACKUP_MARKER_MAGIC):]


class ReachedEndOfFile(Exception):
    """Read a file until its end."""


def open_file_in_dir(path: str) -> Tuple[io.FileIO, Optional[int]]:
    """Open a file and its directory.

    The file is opened in binary mode and created if it does not exist.
    Both file descriptors must be closed after use to prevent them from
    leaking.

    On Windows, the directory is not opened, as it is useless.
    """
    directory = os.path.dirname(path)
    if not os.path.isdir(directory):
        raise ValueError('No directory {}'.format(directory))

    if not os.path.exists(path):
        file_fd = open(path, mode='x+b', buffering=0)
    else:
        file_fd = open(path, mode='r+b', buffering=0)

    if platform.system() == 'Windows':
        # Opening a directory is not possible on Windows, but that is not
        # a problem since Windows does not need to fsync the directory in
        # order to persist metadata
        dir_fd = None
    else:
        dir_fd = os.open(directory, os.O_RDONLY)

    return file_fd, dir_fd


def write_to_file(file_fd: io.FileIO, dir_fileno: Optional[int],
                  data: bytes, fsync: bool=True):
    length_to_write = len(data)
    written = 0
    while written < length_to_write:
        written += file_fd.write(data[written:])
    if fsync:
        fsync_file_and_dir(file_fd.fileno(), dir_fileno)


def fsync_file_and_dir(file_fileno: int, dir_fileno: Optional[int]):
    os.fsync(file_fileno)
    if dir_fileno is not None:
        os.fsync(dir_fileno)


def read_from_file(file_fd: io.FileIO, start: int, stop: int) -> bytes:
    length = stop - start
    assert length >= 0
    file_fd.seek(start)
    data = bytes()
    while file_fd.tell() < stop:
        read_data = file_fd.read(stop - file_fd.tell())
        if read_data == b'':
            raise ReachedEndOfFile('Read until the end of file')
        data += read_data
    assert len(data) == length
    return data


class FakeCache:
    """A cache that doesn't cache anything.

    Because cachetools does not work with maxsize=0.
    """

    def get(self, k):
        pass

    def __setitem__(self, key, value):
        pass

    def pop(self, k, default=None):
        return default

    def clear(self):
        pass


class FileMemory:

    __slots__ = ['_filename', '_tree_conf', '_lock', '_fd_lock', '_cache',
                 '_fd', '_dir_fd', '_wal', 'last_page',
                 '_freelist_start_page', '_root_node_page', '_registry_roots',
                 '_snapshots', '_segments', '_next_segment_id',
                 '_pins', '_online_seq', '_backup_id']

    def __init__(self, filename: str, tree_conf: TreeConf,
                 cache_size: int=512):
        self._filename = filename
        self._tree_conf = tree_conf
        self._lock = rwlock.RWLock()
        # Serializes concurrent seek+read/seek+write sequences on the tree
        # file descriptor
        self._fd_lock = threading.Lock()

        if cache_size == 0:
            self._cache = FakeCache()
        else:
            self._cache = cachetools.LRUCache(maxsize=cache_size)

        self._fd, self._dir_fd = open_file_in_dir(filename)

        # Open snapshots (consistent read transactions) and the retired WAL
        # segments kept around for them
        self._snapshots = list()
        self._segments = dict()
        self._next_segment_id = 0

        # Persistent quality-check drafts pin the creation-time state of the
        # database. Each pin keeps every segment whose id is at least its
        # floor, so the draft baseline stays readable across restarts.
        self._pins = dict()

        # Monotonic sequence of committed sample-mutating transactions, stored
        # in the metadata page and used by drafts to detect online changes
        # made after a draft was created.
        self._online_seq = 0

        # Persistent identity of the logical backup state this file holds,
        # stored at the tail of the metadata page. None for databases that
        # were never restored from a backup.
        self._backup_id = None

        # Root pages of the barcode registry trees ('b2s': barcode -> sample,
        # 's2b': sample -> barcode), the per-sample version tree ('ver'), the
        # draft publish-result tree ('pub'), the subscription event index
        # ('evi') and the subscription state tree ('csub'); 0 means the tree
        # does not exist yet.
        self._registry_roots = {
            'b2s': 0, 's2b': 0, 'ver': 0, 'pub': 0, 'evi': 0, 'csub': 0,
        }

        self._wal = WAL(filename, tree_conf.page_size)
        if self._wal.needs_recovery:
            self.perform_checkpoint(reopen_wal=True)
        # Note: stale segment files are reclaimed by the DraftManager once
        # the BPlusTree is fully constructed, because persistent draft pins
        # must survive a restart while segments of dead snapshots must not.

        # Get the next available page
        self._fd.seek(0, io.SEEK_END)
        last_byte = self._fd.tell()
        self.last_page = int(last_byte / self._tree_conf.page_size)
        self._freelist_start_page = 0

        # Todo: Remove this, it should only be in Tree
        self._root_node_page = 0

    def get_node(self, page: int, tree_conf: Optional[TreeConf]=None):
        """Get a node from storage.

        The cache is not there to prevent hitting the disk, the OS is already
        very good at it. It is there to avoid paying the price of deserializing
        the data to create the Node object and its entry. This is a very
        expensive operation in Python.

        Since we have at most a single writer we can write to cache on
        `set_node` if we invalidate the cache when a transaction is rolled
        back.

        `tree_conf` defaults to the main tree configuration, registry trees
        pass their own.
        """
        node = self._cache.get(page)
        if node is not None:
            return node

        data = self._wal.get_page(page) if self._wal is not None else None
        if not data:
            data = self._read_page(page)

        node = Node.from_page_data(tree_conf or self._tree_conf,
                                   data=data, page=page)
        self._cache[node.page] = node
        return node

    def set_node(self, node: Node):
        self._wal.set_page(node.page, node.dump())
        self._cache[node.page] = node

    def del_node(self, node: Node):
        self._insert_in_freelist(node.page)

    def del_page(self, page: int):
        self._insert_in_freelist(page)

    def set_raw_page(self, page: int, data: bytes):
        """Persist a raw (non-node) page, such as an event payload chain.

        Raw pages bypass the node cache and the node deserializer, but still
        go through the WAL so they take part in the surrounding transaction
        and in checkpoints exactly like node pages.
        """
        assert len(data) == self._tree_conf.page_size
        self._wal.set_page(page, data)
        # The page may have been served as a node before it was recycled;
        # never let the cache hand back that stale node afterwards.
        try:
            self._cache.pop(page, None)
        except TypeError:
            # FakeCache does not implement pop, and never caches anyway
            pass

    def get_raw_page(self, page: int) -> bytes:
        """Read a raw page, honoring the committed WAL if it was rewritten."""
        data = self._wal.get_page(page) if self._wal is not None else None
        if not data:
            data = self._read_page(page)
        assert len(data) == self._tree_conf.page_size
        return data

    def del_raw_page(self, page: int):
        """Return a raw page to the freelist and drop any cached copy."""
        try:
            self._cache.pop(page, None)
        except TypeError:
            pass
        self._insert_in_freelist(page)

    @property
    def read_transaction(self):

        class ReadTransaction:

            def __enter__(self2):
                self._lock.reader_lock.acquire()

            def __exit__(self2, exc_type, exc_val, exc_tb):
                self._lock.reader_lock.release()

        return ReadTransaction()

    @property
    def write_transaction(self):

        class WriteTransaction:

            def __enter__(self2):
                self._lock.writer_lock.acquire()

            def __exit__(self2, exc_type, exc_val, exc_tb):
                if self._wal is not None:
                    if exc_type:
                        # When an error happens in the middle of a write
                        # transaction we must roll it back and clear the cache
                        # because the writer may have partially modified the
                        # Nodes
                        self._wal.rollback()
                        self._cache.clear()
                        self._restore_metadata_after_rollback()
                    else:
                        self._wal.commit()
                self._lock.writer_lock.release()

        return WriteTransaction()

    @property
    def next_available_page(self) -> int:
        last_freelist_page = self._pop_from_freelist()
        if last_freelist_page is not None:
            return last_freelist_page

        self.last_page += 1
        return self.last_page

    def _traverse_free_list(self) -> Tuple[Optional[FreelistNode],
                                           Optional[FreelistNode]]:
        if self._freelist_start_page == 0:
            return None, None

        second_to_last_node = None
        last_node = self.get_node(self._freelist_start_page)

        while last_node.next_page is not None:
            second_to_last_node = last_node
            last_node = self.get_node(second_to_last_node.next_page)

        return second_to_last_node, last_node

    def _insert_in_freelist(self, page: int):
        """Insert a page at the end of the freelist."""
        _, last_node = self._traverse_free_list()

        self.set_node(FreelistNode(self._tree_conf, page=page, next_page=None))

        if last_node is None:
            # Write in metadata that the freelist got a new starting point
            self._freelist_start_page = page
            self.set_metadata(None, None)
        else:
            last_node.next_page = page
            self.set_node(last_node)

    def _pop_from_freelist(self) -> Optional[int]:
        """Remove the last page from the freelist and return its page."""
        second_to_last_node, last_node = self._traverse_free_list()

        if last_node is None:
            # Freelist is completely empty, nothing to pop
            return None

        if second_to_last_node is None:
            # Write in metadata that the freelist is empty
            self._freelist_start_page = 0
            self.set_metadata(None, None)
        else:
            second_to_last_node.next_page = None
            self.set_node(second_to_last_node)

        return last_node.page

    # Todo: make metadata as a normal Node
    def get_metadata(self) -> tuple:
        data = self._wal.get_page(0) if self._wal is not None else None
        if not data:
            try:
                data = self._read_page(0)
            except ReachedEndOfFile:
                raise ValueError('Metadata not set yet')
        end_root_node_page = PAGE_REFERENCE_BYTES
        root_node_page = int.from_bytes(
            data[0:end_root_node_page], ENDIAN
        )
        end_page_size = end_root_node_page + OTHERS_BYTES
        page_size = int.from_bytes(
            data[end_root_node_page:end_page_size], ENDIAN
        )
        end_order = end_page_size + OTHERS_BYTES
        order = int.from_bytes(
            data[end_page_size:end_order], ENDIAN
        )
        end_key_size = end_order + OTHERS_BYTES
        key_size = int.from_bytes(
            data[end_order:end_key_size], ENDIAN
        )
        end_value_size = end_key_size + OTHERS_BYTES
        value_size = int.from_bytes(
            data[end_key_size:end_value_size], ENDIAN
        )
        end_freelist_start_page = end_value_size + PAGE_REFERENCE_BYTES
        self._freelist_start_page = int.from_bytes(
            data[end_value_size:end_freelist_start_page], ENDIAN
        )
        end_b2s_root_page = end_freelist_start_page + PAGE_REFERENCE_BYTES
        self._registry_roots['b2s'] = int.from_bytes(
            data[end_freelist_start_page:end_b2s_root_page], ENDIAN
        )
        end_s2b_root_page = end_b2s_root_page + PAGE_REFERENCE_BYTES
        self._registry_roots['s2b'] = int.from_bytes(
            data[end_b2s_root_page:end_s2b_root_page], ENDIAN
        )
        # Extended metadata (zeroed in databases written before drafts):
        #   [end_s2b_root_page : +4]  version tree root
        #   [+4 : +12]                global online mutation sequence (u64)
        #   [+12 : +16]               draft publish-result tree root
        end_ver_root_page = end_s2b_root_page + PAGE_REFERENCE_BYTES
        self._registry_roots['ver'] = int.from_bytes(
            data[end_s2b_root_page:end_ver_root_page], ENDIAN
        )
        end_online_seq = end_ver_root_page + 8
        self._online_seq = int.from_bytes(
            data[end_ver_root_page:end_online_seq], ENDIAN
        )
        end_pub_root_page = end_online_seq + PAGE_REFERENCE_BYTES
        self._registry_roots['pub'] = int.from_bytes(
            data[end_online_seq:end_pub_root_page], ENDIAN
        )
        # Subscription extension (zeroed in databases written before
        # subscriptions): [end_pub_root_page : +4] event index root,
        # [+4 : +8] subscription state root. Missing bytes read as zero,
        # meaning the subscription trees have not been created yet.
        end_evi_root_page = end_pub_root_page + PAGE_REFERENCE_BYTES
        self._registry_roots['evi'] = int.from_bytes(
            data[end_pub_root_page:end_evi_root_page], ENDIAN
        )
        end_csub_root_page = end_evi_root_page + PAGE_REFERENCE_BYTES
        self._registry_roots['csub'] = int.from_bytes(
            data[end_evi_root_page:end_csub_root_page], ENDIAN
        )
        # Backup identity marker at the very tail of the page (zeroed on
        # databases that have never been restored)
        self._backup_id = parse_backup_marker(data)
        self._tree_conf = TreeConf(
            page_size, order, key_size, value_size, self._tree_conf.serializer
        )
        self._root_node_page = root_node_page
        return root_node_page, self._tree_conf

    def set_metadata(self, root_node_page: Optional[int],
                     tree_conf: Optional[TreeConf]):
        """Write the metadata page through the WAL.

        Going through the WAL makes metadata changes part of the enclosing
        write transaction: they are committed and rolled back together with
        the data they describe.

        Files written before the barcode registry existed have zeros in the
        registry root fields, which reads back as "registry not created yet".
        The same zeroed extension covers the version/publish trees, the
        online sequence counter and the subscription trees. The backup
        identity marker at the tail of the page is preserved across these
        rewrites so ordinary writes on a restored database never lose the
        identity its increments are matched against.
        """
        if root_node_page is not None:
            self._root_node_page = root_node_page

        if tree_conf is not None:
            self._tree_conf = tree_conf

        if self._backup_id is None:
            # No in-memory marker yet: keep whatever the previously
            # committed metadata page carried (typically nothing)
            existing = self._wal.get_page(0) if self._wal else None
            if not existing:
                try:
                    existing = self._read_page(0)
                except ReachedEndOfFile:
                    existing = None
            if existing:
                self._backup_id = parse_backup_marker(existing)

        header = (
            self._root_node_page.to_bytes(PAGE_REFERENCE_BYTES, ENDIAN) +
            self._tree_conf.page_size.to_bytes(OTHERS_BYTES, ENDIAN) +
            self._tree_conf.order.to_bytes(OTHERS_BYTES, ENDIAN) +
            self._tree_conf.key_size.to_bytes(OTHERS_BYTES, ENDIAN) +
            self._tree_conf.value_size.to_bytes(OTHERS_BYTES, ENDIAN) +
            self._freelist_start_page.to_bytes(PAGE_REFERENCE_BYTES, ENDIAN) +
            self._registry_roots['b2s'].to_bytes(PAGE_REFERENCE_BYTES,
                                                 ENDIAN) +
            self._registry_roots['s2b'].to_bytes(PAGE_REFERENCE_BYTES,
                                                 ENDIAN) +
            self._registry_roots['ver'].to_bytes(PAGE_REFERENCE_BYTES,
                                                 ENDIAN) +
            int(self._online_seq).to_bytes(8, ENDIAN) +
            self._registry_roots['pub'].to_bytes(PAGE_REFERENCE_BYTES,
                                                 ENDIAN) +
            self._registry_roots['evi'].to_bytes(PAGE_REFERENCE_BYTES,
                                                 ENDIAN) +
            self._registry_roots['csub'].to_bytes(PAGE_REFERENCE_BYTES,
                                                  ENDIAN)
        )
        assert len(header) == 56
        # The backup identity marker lives at the tail of the metadata page
        # and is preserved across every ordinary metadata rewrite, so it
        # commits and checkpoints together with the state it identifies.
        if self._backup_id is None:
            marker = bytes(BACKUP_MARKER_LENGTH)
        else:
            marker = encode_backup_marker(self._backup_id)
        padding_length = (
            self._tree_conf.page_size - len(header) - len(marker)
        )
        assert padding_length >= 0
        data = header + bytes(padding_length) + marker
        self._wal.set_page(0, data)

    def set_backup_id(self, backup_id: Optional[bytes],
                      roots: Optional[dict]=None):
        """Record the logical backup identity of this file's current state.

        Must be called inside a write transaction; like every metadata
        change it is committed or rolled back together with the enclosing
        WAL transaction. `roots` optionally switches the main and registry
        root pages in the same metadata write, which is how an increment
        replay commits its new tree roots together with its new identity.
        """
        if backup_id is not None and len(backup_id) != BACKUP_MARKER_ID_BYTES:
            raise ValueError('Backup id must be {} bytes'.format(
                BACKUP_MARKER_ID_BYTES))
        if roots is not None:
            self._root_node_page = roots['main']
            self._registry_roots['b2s'] = roots['b2s']
            self._registry_roots['s2b'] = roots['s2b']
        self._backup_id = None if backup_id is None else bytes(backup_id)
        self.set_metadata(None, None)

    def _restore_metadata_after_rollback(self):
        """Restore the in-memory metadata to the last committed state."""
        try:
            self.get_metadata()
        except ValueError:
            self._root_node_page = 0
            self._freelist_start_page = 0
            self._registry_roots = {
                'b2s': 0, 's2b': 0, 'ver': 0, 'pub': 0, 'evi': 0,
                'csub': 0,
            }
            self._online_seq = 0
            self._backup_id = None

    @property
    def backup_id(self) -> Optional[bytes]:
        """Backup identity of the current state, or None for native files."""
        return self._backup_id

    def close(self):
        if self._fd.closed:
            logger.info('FileMemory is already closed')
            return
        self.perform_checkpoint()
        self._gc_segments()
        self._fd.close()
        if self._dir_fd is not None:
            os.close(self._dir_fd)
            self._dir_fd = None

    def perform_checkpoint(self, reopen_wal=False):
        """Merge the committed WAL frames back into the tree file.

        When snapshots are open, the previous version of every overwritten
        page is first saved into a segment (the retired WAL file, extended
        with pre-image frames) so the snapshots keep reading the state of the
        tree as of when they were opened. The WAL file itself is only
        discarded after the tree file has been fsynced, so a crash in the
        middle of the checkpoint is repaired by replaying the WAL at the next
        open.
        """
        wal = self._wal
        if wal is None:
            return
        logger.info('Performing checkpoint of %s', self._filename)
        if wal._not_committed_pages:
            logger.warning('Checkpoint with uncommitted data, discarding it')

        pages = wal.committed_page_numbers()

        segment = None
        if pages and (self._snapshots or self._pins):
            preimages = dict()
            for page in pages:
                if page == 0:
                    # Snapshots and draft baselines captured the root pages
                    # when they opened/created, they never read page 0
                    continue
                try:
                    preimages[page] = self._read_page(page)
                except ReachedEndOfFile:
                    # The page was created after the last checkpoint, there
                    # is no previous version to save
                    pass
            segment = wal.retire(preimages, self._next_segment_id)
            self._segments[segment.id] = segment
            self._next_segment_id += 1

        for page in pages:
            self._write_page_in_tree(page, wal.read_committed_page(page),
                                     fsync=False)
        fsync_file_and_dir(self._fd.fileno(), self._dir_fd)

        if segment is None:
            wal.discard()

        if reopen_wal:
            self._wal = WAL(self._filename, self._tree_conf.page_size)
        else:
            self._wal = None

    def _gc_segments(self):
        """Discard the segments no open snapshot or draft pin can need."""
        keep_floors = [s._first_segment_id for s in self._snapshots]
        keep_floors.extend(pin.floor for pin in self._pins.values())
        if keep_floors:
            min_first_segment = min(keep_floors)
        else:
            min_first_segment = self._next_segment_id
        for segment_id in list(self._segments):
            if segment_id < min_first_segment:
                self._segments.pop(segment_id).discard()

    def _delete_stale_segments(self):
        """Remove segment files left over by a previous process.

        Snapshots never survive a process restart, so the segments kept for
        them are pure garbage once the file is reopened.
        """
        for path in glob.glob(self._filename + '-wal.seg-*'):
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass

    def _read_page(self, page: int) -> bytes:
        start = page * self._tree_conf.page_size
        stop = start + self._tree_conf.page_size
        assert stop - start == self._tree_conf.page_size
        with self._fd_lock:
            return read_from_file(self._fd, start, stop)

    def _write_page_in_tree(self, page: int, data: Union[bytes, bytearray],
                            fsync: bool=True):
        """Write a page of data in the tree file itself.

        To be used during checkpoints and other non-standard uses.
        """
        assert len(data) == self._tree_conf.page_size
        with self._fd_lock:
            self._fd.seek(page * self._tree_conf.page_size)
            write_to_file(self._fd, self._dir_fd, data, fsync=fsync)

    def __repr__(self):
        return '<FileMemory: {}>'.format(self._filename)


class FrameType(enum.Enum):
    PAGE = 1
    COMMIT = 2
    ROLLBACK = 3
    # Previous version of a tree page, saved for open snapshots when the WAL
    # is retired into a segment during a checkpoint. Ignored during recovery.
    PREIMAGE = 4


class WAL:

    __slots__ = ['filename', '_fd', '_dir_fd', '_page_size', '_lock',
                 '_committed_pages', '_not_committed_pages', 'needs_recovery']

    FRAME_HEADER_LENGTH = (
        FRAME_TYPE_BYTES + PAGE_REFERENCE_BYTES
    )

    def __init__(self, filename: str, page_size: int):
        self.filename = filename + '-wal'
        self._fd, self._dir_fd = open_file_in_dir(self.filename)
        self._page_size = page_size
        self._lock = threading.Lock()
        self._committed_pages = dict()
        self._not_committed_pages = dict()

        self._fd.seek(0, io.SEEK_END)
        if self._fd.tell() == 0:
            self._create_header()
            self.needs_recovery = False
        else:
            logger.warning('Found an existing WAL file, '
                           'the B+Tree was not closed properly')
            self.needs_recovery = True
            self._load_wal()

    def committed_page_numbers(self) -> list:
        """The page numbers with committed frames, in commit order."""
        return list(self._committed_pages)

    def read_committed_page(self, page: int) -> bytes:
        return self.read_at(self._committed_pages[page], self._page_size)

    def read_at(self, start: int, length: int) -> bytes:
        """Read raw bytes from the WAL file, safe against concurrent writes."""
        with self._lock:
            return read_from_file(self._fd, start, start + length)

    def retire(self, preimages: Dict[int, bytes],
               segment_id: int) -> 'Segment':
        """Turn the WAL into a read-only segment kept for open snapshots.

        The pre-images (previous versions of tree pages the checkpoint is
        about to overwrite) are appended to the file, then the file is
        renamed aside. The returned Segment keeps serving both the committed
        frames and the pre-images until no snapshot needs it anymore.
        """
        preimage_index = dict()
        for page, page_data in preimages.items():
            preimage_index[page] = self._add_frame(FrameType.PREIMAGE,
                                                   page, page_data)
        segment_filename = '{}.seg-{}'.format(self.filename, segment_id)
        os.rename(self.filename, segment_filename)
        # The pre-image frames were written without per-frame fsync; flush
        # the retired file and the directory (which persists the rename)
        # before the checkpoint starts overwriting tree pages.
        fsync_file_and_dir(self._fd.fileno(), self._dir_fd)
        return Segment(segment_id, segment_filename, self, preimage_index)

    def discard(self):
        """Close the WAL and remove its file."""
        try:
            os.unlink(self.filename)
        except FileNotFoundError:
            pass
        if self._dir_fd is not None:
            os.fsync(self._dir_fd)
        self._close()

    def _close(self):
        self._fd.close()
        if self._dir_fd is not None:
            os.close(self._dir_fd)
            self._dir_fd = None

    def _create_header(self):
        data = self._page_size.to_bytes(OTHERS_BYTES, ENDIAN)
        self._fd.seek(0)
        write_to_file(self._fd, self._dir_fd, data, True)

    def _load_wal(self):
        self._fd.seek(0)
        header_data = read_from_file(self._fd, 0, OTHERS_BYTES)
        assert int.from_bytes(header_data, ENDIAN) == self._page_size

        while True:
            try:
                self._load_next_frame()
            except ReachedEndOfFile:
                # The last frame was only partially written, the batch it
                # belonged to never committed: ignore it
                break
        if self._not_committed_pages:
            logger.warning('WAL has uncommitted data, discarding it')
            self._not_committed_pages = dict()

    def _load_next_frame(self):
        start = self._fd.tell()
        stop = start + self.FRAME_HEADER_LENGTH
        data = read_from_file(self._fd, start, stop)

        frame_type = int.from_bytes(data[0:FRAME_TYPE_BYTES], ENDIAN)
        page = int.from_bytes(
            data[FRAME_TYPE_BYTES:FRAME_TYPE_BYTES+PAGE_REFERENCE_BYTES],
            ENDIAN
        )

        frame_type = FrameType(frame_type)
        if frame_type in (FrameType.PAGE, FrameType.PREIMAGE):
            self._fd.seek(stop + self._page_size)

        self._index_frame(frame_type, page, stop)

    def _index_frame(self, frame_type: FrameType, page: int, page_start: int):
        if frame_type is FrameType.PAGE:
            self._not_committed_pages[page] = page_start
        elif frame_type is FrameType.COMMIT:
            self._committed_pages.update(self._not_committed_pages)
            self._not_committed_pages = dict()
        elif frame_type is FrameType.ROLLBACK:
            self._not_committed_pages = dict()
        elif frame_type is FrameType.PREIMAGE:
            # Only meaningful to snapshots of a previous process, ignore
            pass
        else:
            assert False

    def _add_frame(self, frame_type: FrameType, page: Optional[int]=None,
                   page_data: Optional[bytes]=None) -> int:
        if frame_type in (FrameType.PAGE, FrameType.PREIMAGE) and (
                page is None or not page_data):
            raise ValueError('PAGE frame without page data')
        if page_data and len(page_data) != self._page_size:
            raise ValueError('Page data is different from page size')
        if page is None:
            page = 0
        if frame_type not in (FrameType.PAGE, FrameType.PREIMAGE):
            page_data = b''
        data = (
            frame_type.value.to_bytes(FRAME_TYPE_BYTES, ENDIAN) +
            page.to_bytes(PAGE_REFERENCE_BYTES, ENDIAN) +
            page_data
        )
        with self._lock:
            self._fd.seek(0, io.SEEK_END)
            write_to_file(self._fd, self._dir_fd, data,
                          fsync=frame_type in (FrameType.COMMIT,
                                               FrameType.ROLLBACK))
            data_start = self._fd.tell() - len(page_data)
        self._index_frame(frame_type, page, data_start)
        return data_start

    def get_page(self, page: int) -> Optional[bytes]:
        page_start = None
        for store in (self._not_committed_pages, self._committed_pages):
            page_start = store.get(page)
            if page_start:
                break

        if not page_start:
            return None

        return self.read_at(page_start, self._page_size)

    def set_page(self, page: int, page_data: bytes):
        self._add_frame(FrameType.PAGE, page, page_data)

    def commit(self):
        # Commit is a no-op when there is no uncommitted pages
        if self._not_committed_pages:
            self._add_frame(FrameType.COMMIT)

    def rollback(self):
        # Rollback is a no-op when there is no uncommitted pages
        if self._not_committed_pages:
            self._add_frame(FrameType.ROLLBACK)

    def __repr__(self):
        return '<WAL: {}>'.format(self.filename)


class Segment:
    """A retired WAL file kept alive for snapshots and draft baselines.

    It serves two kinds of pages to readers anchored before the checkpoint
    that created it: the committed frames of the WAL at that time and the
    pre-images of the tree pages the checkpoint overwrote.

    The reader is either the live :class:`WAL` object that retired the file
    (same process) or a :class:`SegmentReader` reopened after a restart.
    """

    __slots__ = ['id', 'filename', '_reader', 'preimage_index']

    def __init__(self, id_: int, filename: str, reader,
                 preimage_index: Dict[int, int]):
        self.id = id_
        self.filename = filename
        self._reader = reader
        self.preimage_index = preimage_index

    def read_preimage(self, page: int) -> bytes:
        return self._reader.read_at(self.preimage_index[page],
                                    self._reader._page_size)

    def discard(self):
        try:
            os.unlink(self.filename)
        except FileNotFoundError:
            pass
        self._reader._close()

    def __repr__(self):
        return '<Segment: {}>'.format(self.filename)


class SegmentReader:
    """Read-only access to a retired segment file after a process restart.

    Its frame layout is identical to a WAL file (4-byte page-size header,
    then frames of a 5-byte header plus a page for PAGE/PREIMAGE frames).
    A truncated tail frame (crash while the segment was being written) is
    ignored, exactly like a partial WAL frame during recovery.
    """

    __slots__ = ['filename', '_page_size', '_lock', '_fd']

    def __init__(self, filename: str, page_size: int):
        self.filename = filename
        self._page_size = page_size
        self._lock = threading.Lock()
        self._fd = open(filename, mode='rb', buffering=0)

    def read_at(self, start: int, length: int) -> bytes:
        with self._lock:
            return read_from_file(self._fd, start, start + length)

    def scan_preimages(self) -> Dict[int, int]:
        """Return ``{page: offset_of_preimage_page_data}`` for valid frames."""
        index = dict()
        with self._lock:
            header_data = read_from_file(self._fd, 0, OTHERS_BYTES)
            assert int.from_bytes(header_data, ENDIAN) == self._page_size
            while True:
                start = self._fd.tell()
                try:
                    frame_header = read_from_file(
                        self._fd, start, start + WAL.FRAME_HEADER_LENGTH)
                except ReachedEndOfFile:
                    break
                if len(frame_header) < WAL.FRAME_HEADER_LENGTH:
                    break
                frame_type_int = int.from_bytes(
                    frame_header[0:FRAME_TYPE_BYTES], ENDIAN)
                page = int.from_bytes(
                    frame_header[FRAME_TYPE_BYTES:
                                 FRAME_TYPE_BYTES + PAGE_REFERENCE_BYTES],
                    ENDIAN)
                try:
                    frame_type = FrameType(frame_type_int)
                except ValueError:
                    break
                data_start = start + WAL.FRAME_HEADER_LENGTH
                if frame_type in (FrameType.PAGE, FrameType.PREIMAGE):
                    try:
                        read_from_file(self._fd, data_start,
                                       data_start + self._page_size)
                    except ReachedEndOfFile:
                        # Truncated page data: this frame never landed fully
                        break
                    if frame_type is FrameType.PREIMAGE:
                        index[page] = data_start
                    self._fd.seek(data_start + self._page_size)
                # COMMIT/ROLLBACK frames carry no page data; the header read
                # already left the descriptor right after the frame header.
        return index

    def _close(self):
        if not self._fd.closed:
            self._fd.close()

    def close(self):
        self._close()

    def __repr__(self):
        return '<SegmentReader: {}>'.format(self.filename)
