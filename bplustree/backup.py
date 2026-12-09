"""Snapshot-based full and incremental backups for disaster recovery.

A backup is produced from an open read transaction (:class:`Snapshot`), so
it always reflects exactly the state the read transaction saw when it
opened: writes committed on the source afterwards cannot enter it, even
when the source keeps confirming batches and merging its WAL while the
read transaction stays open.

Only the online library is delivered: the main sample tree (sample numbers
and exact content bytes, including overflow pages) and the two barcode
registry trees (barcode -> sample and sample -> barcode, including
tombstones that record unbindings). Named drafts, subscription state and
their progress live in separate trees and files and are never copied.

Backup sets are self-contained directories:

* :func:`create_full_backup` writes a manifest plus a physical page image
  of every page reachable from the three root pages captured by the read
  transaction.
* :func:`restore_full_backup` turns such a directory into a standalone
  database file that opens with the ordinary :class:`BPlusTree` API.
* :func:`create_incremental_backup` compares a later read transaction with
  the full backup and only ships the page images whose bytes changed, so
  the transfer stays proportional to the actual churn.
* :func:`apply_incremental_backup` updates a standby restored from the
  matching full backup. The increment is replayed through the standby's
  own WAL, so a crash at any point reopens into either the complete base
  state or the complete target state, and submitting the same increment
  again after an unanswered attempt simply reaches the target state.

An increment carries the identity of its base backup. Applying it to a
standby restored from a different full backup is rejected before anything
is written, leaving the standby fully openable and readable.
"""
import hashlib
import json
import os
import threading
import uuid

from .const import ENDIAN
from .memory import BACKUP_MARKER_ID_BYTES
from .node import LonelyRootNode, LeafNode, RootNode, InternalNode

#: Manifest format identifier
BACKUP_FORMAT = 'bplustree-backup/1'

#: Kind marker for full backups
KIND_FULL = 'full'

#: Kind marker for incremental backups
KIND_INCREMENTAL = 'incremental'

#: File holding the JSON manifest inside a backup directory
MANIFEST_NAME = 'manifest.json'

#: File holding the framed page images inside a backup directory
PAGES_NAME = 'pages.data'

#: The three trees that make up the online library
TREE_NAMES = ('main', 'b2s', 's2b')


class BackupError(ValueError):
    """Base class for backup creation and restore failures."""


class BackupMismatchError(BackupError):
    """An increment does not match the state of the standby database.

    Raised when the increment was built on a different full backup, or the
    standby configuration differs. Nothing is written when this is raised,
    so the standby stays in its previous, fully readable state.
    """


# ############################# manifest ################################


def _new_backup_id() -> bytes:
    return uuid.uuid4().bytes


def _backup_id_hex(backup_id: bytes) -> str:
    return bytes(backup_id).hex()


def _backup_id_from_hex(text: str) -> bytes:
    try:
        backup_id = bytes.fromhex(text)
    except (TypeError, ValueError):
        raise BackupError('Invalid backup id in manifest: {!r}'.format(text))
    if len(backup_id) != BACKUP_MARKER_ID_BYTES:
        raise BackupError('Invalid backup id length in manifest')
    return backup_id


def _atomic_write_json(path: str, payload: dict):
    """Durably write a JSON manifest via temp file + atomic rename."""
    directory = os.path.dirname(path) or '.'
    tmp_path = '{}.tmp-{}-{}'.format(
        path, os.getpid(), threading.get_ident())
    data = json.dumps(payload, sort_keys=True,
                      separators=(',', ':')).encode('utf-8')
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


def _read_manifest(directory: str) -> dict:
    path = os.path.join(directory, MANIFEST_NAME)
    try:
        with open(path, 'r', encoding='utf-8') as f:
            manifest = json.load(f)
    except FileNotFoundError:
        raise BackupError(
            'No backup manifest found in {}'.format(directory))
    except ValueError as exc:
        raise BackupError(
            'Corrupt backup manifest in {}: {}'.format(directory, exc))
    if not isinstance(manifest, dict):
        raise BackupError('Invalid backup manifest in {}'.format(directory))
    if manifest.get('format') != BACKUP_FORMAT:
        raise BackupError(
            'Unsupported backup format: {!r}'.format(manifest.get('format')))
    return manifest


def _conf_of_snapshot(snapshot) -> dict:
    conf = snapshot._tree._tree_conf
    return {
        'page_size': conf.page_size,
        'order': conf.order,
        'key_size': conf.key_size,
        'value_size': conf.value_size,
    }


def _check_manifest_conf(manifest: dict, conf: dict):
    stored = manifest.get('conf')
    if not isinstance(stored, dict) or any(
            stored.get(name) != conf[name] for name in
            ('page_size', 'order', 'key_size', 'value_size')):
        raise BackupMismatchError(
            'Tree configuration of the backup does not match the database')


# ########################### page collection ###########################


def _read_snapshot_page(snapshot, page: int) -> bytes:
    return snapshot._read_page(page)


def _collect_main_pages(snapshot) -> dict:
    """Every page reachable from the snapshot's main tree root."""
    pages = dict()
    pending = [snapshot._main_root]
    while pending:
        page = pending.pop()
        if page in pages:
            continue
        data = _read_snapshot_page(snapshot, page)
        pages[page] = data
        node = snapshot._get_main_node(page)
        if isinstance(node, (LonelyRootNode, LeafNode)):
            for record in node.entries:
                next_page = record.overflow_page
                while next_page is not None:
                    if next_page in pages:
                        break
                    overflow = snapshot._get_main_node(next_page)
                    pages[next_page] = _read_snapshot_page(
                        snapshot, next_page)
                    next_page = overflow.next_page
        elif isinstance(node, (RootNode, InternalNode)):
            for reference in node.entries:
                pending.append(reference.before)
                pending.append(reference.after)
    return pages


def _collect_registry_pages(snapshot, name: str) -> dict:
    """Every page reachable from a registry tree root in the snapshot."""
    root_page = {'b2s': snapshot._b2s_root,
                 's2b': snapshot._s2b_root}[name]
    get_node = {'b2s': snapshot._get_b2s_node,
                's2b': snapshot._get_s2b_node}[name]
    pages = dict()
    if not root_page:
        return pages
    pending = [root_page]
    while pending:
        page = pending.pop()
        if page in pages:
            continue
        pages[page] = _read_snapshot_page(snapshot, page)
        node = get_node(page)
        if isinstance(node, (RootNode, InternalNode)):
            for reference in node.entries:
                pending.append(reference.before)
                pending.append(reference.after)
    return pages


def _collect_all_pages(snapshot) -> dict:
    pages = dict()
    pages.update(_collect_main_pages(snapshot))
    for name in ('b2s', 's2b'):
        pages.update(_collect_registry_pages(snapshot, name))
    return pages


def _root_pages_of_manifest(manifest: dict) -> dict:
    roots = manifest.get('roots')
    if not isinstance(roots, dict):
        raise BackupError('Manifest is missing tree roots')
    try:
        return {name: int(roots[name]) for name in TREE_NAMES}
    except (KeyError, TypeError, ValueError):
        raise BackupError('Manifest has invalid tree roots')


# ############################# fingerprint #############################


def _fingerprint(snapshot) -> str:
    """A logical hash of every online key/value visible to the snapshot.

    Hashing the logical records (rather than raw page bytes) makes the
    fingerprint independent of page allocation, while still covering every
    sample number, every exact content byte and every barcode ownership,
    including unbinding tombstones.
    """
    digest = hashlib.sha256()
    for record in snapshot._iter_slice(slice(None)):
        digest.update(b'k')
        digest.update(record.key.to_bytes(8, ENDIAN))
        digest.update(b'v')
        digest.update(snapshot._value_from_record(record))

    for name, get_node, root_page in (
            ('b2s', snapshot._get_b2s_node, snapshot._b2s_root),
            ('s2b', snapshot._get_s2b_node, snapshot._s2b_root)):
        digest.update(b't')
        digest.update(name.encode('ascii'))
        if not root_page:
            continue
        node = get_node(root_page)
        while not isinstance(node, (LonelyRootNode, LeafNode)):
            node = get_node(node.smallest_entry.before)
        while True:
            for entry in node.entries:
                digest.update(b'r')
                digest.update(entry.dump())
            if node.next_page:
                node = get_node(node.next_page)
            else:
                break
    return digest.hexdigest()


# ########################### framed page file ##########################


def _write_page_frames(path: str, page_size: int, pages: dict):
    """Write ``{page: page_bytes}`` as length-prefixed frames."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        for page in sorted(pages):
            data = pages[page]
            if len(data) != page_size:
                raise BackupError(
                    'Page {} has an unexpected size'.format(page))
            frame = (
                int(page).to_bytes(4, ENDIAN) +
                page_size.to_bytes(4, ENDIAN) +
                data
            )
            os.write(fd, frame)
        os.fsync(fd)
    finally:
        os.close(fd)


def _iter_page_frames(path: str, expected_page_size: int):
    """Yield ``(page, data)`` frames, tolerating a truncated final frame."""
    with open(path, 'rb') as f:
        while True:
            header = f.read(8)
            if not header:
                return
            if len(header) < 8:
                raise BackupError(
                    'Truncated frame header in {}'.format(path))
            page = int.from_bytes(header[0:4], ENDIAN)
            page_size = int.from_bytes(header[4:8], ENDIAN)
            if page_size != expected_page_size:
                raise BackupError(
                    'Page size mismatch inside {}: got {}, expected {}'.format(
                        path, page_size, expected_page_size))
            data = f.read(page_size)
            if len(data) < page_size:
                raise BackupError(
                    'Truncated page data for page {} in {}'.format(page, path))
            yield page, data


# ############################# full backup #############################


def create_full_backup(snapshot, directory: str) -> dict:
    """Create a complete backup of a read transaction in `directory`.

    The directory is created and must not already contain a backup. The
    returned manifest is also durably written as ``manifest.json`` inside
    the directory. The backup only covers online sample numbers, content
    bytes and barcode ownerships; drafts and subscriptions are excluded.
    """
    snapshot._check_open()
    if os.path.exists(directory):
        if os.listdir(directory):
            raise BackupError(
                'Backup directory {} already exists and is not empty'.format(
                    directory))
    else:
        os.makedirs(directory)

    backup_id = _new_backup_id()
    roots = {
        'main': snapshot._main_root,
        'b2s': snapshot._b2s_root,
        's2b': snapshot._s2b_root,
    }
    pages = _collect_all_pages(snapshot)
    _write_page_frames(os.path.join(directory, PAGES_NAME),
                       snapshot._tree._tree_conf.page_size, pages)

    manifest = {
        'format': BACKUP_FORMAT,
        'kind': KIND_FULL,
        'backup_id': _backup_id_hex(backup_id),
        'conf': _conf_of_snapshot(snapshot),
        'roots': roots,
        'page_count': len(pages),
        'max_page': max(pages) if pages else 0,
        'fingerprint': _fingerprint(snapshot),
    }
    _atomic_write_json(os.path.join(directory, MANIFEST_NAME), manifest)
    return manifest


# ########################### incremental backup ########################


def create_incremental_backup(snapshot, full_backup_dir: str,
                              directory: str) -> dict:
    """Create an increment from a full backup to a later read transaction.

    `full_backup_dir` is the full backup used as the base and `snapshot` is
    a read transaction of the same source library opened later. Only the
    page images that differ from the base are written, together with the
    three root pages as of the snapshot.
    """
    snapshot._check_open()
    base_manifest = _read_manifest(full_backup_dir)
    if base_manifest.get('kind') not in (KIND_FULL, KIND_INCREMENTAL):
        raise BackupError(
            '{} is not a usable backup base'.format(full_backup_dir))
    _check_manifest_conf(base_manifest, _conf_of_snapshot(snapshot))

    base_pages = dict()
    page_size = snapshot._tree._tree_conf.page_size
    for page, data in _iter_page_frames(
            os.path.join(full_backup_dir, PAGES_NAME), page_size):
        base_pages[page] = data

    current_pages = _collect_all_pages(snapshot)
    changed_pages = dict()
    for page, data in current_pages.items():
        if base_pages.get(page) != data:
            changed_pages[page] = data

    if os.path.exists(directory):
        if os.listdir(directory):
            raise BackupError(
                'Backup directory {} already exists and is not empty'.format(
                    directory))
    else:
        os.makedirs(directory)

    _write_page_frames(os.path.join(directory, PAGES_NAME),
                       page_size, changed_pages)

    manifest = {
        'format': BACKUP_FORMAT,
        'kind': KIND_INCREMENTAL,
        'backup_id': _backup_id_hex(_new_backup_id()),
        'base_backup_id': base_manifest['backup_id'],
        'base_fingerprint': base_manifest['fingerprint'],
        'root_backup_id': base_manifest.get(
            'root_backup_id', base_manifest['backup_id']),
        'conf': _conf_of_snapshot(snapshot),
        'roots': {
            'main': snapshot._main_root,
            'b2s': snapshot._b2s_root,
            's2b': snapshot._s2b_root,
        },
        'changed_page_count': len(changed_pages),
        'fingerprint': _fingerprint(snapshot),
    }
    _atomic_write_json(os.path.join(directory, MANIFEST_NAME), manifest)
    return manifest


# ############################# restore #################################


def _build_metadata_page(page_size: int, roots: dict, conf: dict,
                         backup_id: bytes) -> bytes:
    """Build the page-0 image of a restored database."""
    from .memory import encode_backup_marker
    header = (
        int(roots['main']).to_bytes(4, ENDIAN) +
        int(conf['page_size']).to_bytes(4, ENDIAN) +
        int(conf['order']).to_bytes(4, ENDIAN) +
        int(conf['key_size']).to_bytes(4, ENDIAN) +
        int(conf['value_size']).to_bytes(4, ENDIAN) +
        # Empty freelist; freed pages of the source are simply absent
        (0).to_bytes(4, ENDIAN) +
        int(roots['b2s']).to_bytes(4, ENDIAN) +
        int(roots['s2b']).to_bytes(4, ENDIAN) +
        # No version / publish / subscription trees on a restored library
        (0).to_bytes(4, ENDIAN) +
        (0).to_bytes(8, ENDIAN) +
        (0).to_bytes(4, ENDIAN) +
        (0).to_bytes(4, ENDIAN) +
        (0).to_bytes(4, ENDIAN)
    )
    assert len(header) == 56
    marker = encode_backup_marker(backup_id)
    padding = page_size - len(header) - len(marker)
    assert padding >= 0
    return header + bytes(padding) + marker


def _prepare_target_path(path: str):
    """Ensure the target database and its stale sidecar files are gone."""
    directory = os.path.dirname(os.path.abspath(path))
    if not os.path.isdir(directory):
        raise BackupError('No directory {}'.format(directory))
    for suffix in ('', '-wal'):
        sidecar = path + suffix
        if os.path.exists(sidecar):
            raise BackupError(
                'A file already exists at {}'.format(sidecar))
    # A restored library never carries segments or draft stores
    import glob
    for stale in glob.glob(path + '-wal.seg-*'):
        os.unlink(stale)


def restore_full_backup(full_backup_dir: str, path: str) -> dict:
    """Restore a full backup as a standalone database file at `path`.

    The resulting file opens with the regular :class:`BPlusTree` API and
    presents exactly the state of the read transaction the backup captured.
    No source library or source-side file is accessed.
    """
    manifest = _read_manifest(full_backup_dir)
    if manifest.get('kind') != KIND_FULL:
        raise BackupError(
            '{} is not a full backup'.format(full_backup_dir))
    conf = manifest.get('conf')
    if not isinstance(conf, dict):
        raise BackupError('Manifest is missing the tree configuration')
    page_size = int(conf['page_size'])
    roots = _root_pages_of_manifest(manifest)
    backup_id = _backup_id_from_hex(manifest['backup_id'])

    _prepare_target_path(path)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        os.write(fd, _build_metadata_page(
            page_size, roots, conf, backup_id))
        for page, data in _iter_page_frames(
                os.path.join(full_backup_dir, PAGES_NAME), page_size):
            if page == 0:
                raise BackupError('Backup data must not override page 0')
            os.lseek(fd, page * page_size, os.SEEK_SET)
            os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    dir_fd = os.open(os.path.dirname(os.path.abspath(path)), os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
    return manifest


def _open_standby(path: str, conf: dict):
    # Imported lazily to avoid an import cycle at module load time
    from .tree import BPlusTree
    return BPlusTree(
        path,
        page_size=conf['page_size'], order=conf['order'],
        key_size=conf['key_size'], value_size=conf['value_size'],
        cache_size=0,
    )


def apply_incremental_backup(incremental_backup_dir: str, path: str) -> dict:
    """Apply an incremental backup to a standby restored from its base.

    The whole increment is replayed in one WAL transaction, so a crash
    leaves either the complete base state or the complete target state.
    A mismatch (different base backup or incompatible configuration) is
    rejected before any write. Re-applying an already effective increment
    is a successful no-op.
    """
    manifest = _read_manifest(incremental_backup_dir)
    if manifest.get('kind') != KIND_INCREMENTAL:
        raise BackupError(
            '{} is not an incremental backup'.format(
                incremental_backup_dir))
    conf = manifest.get('conf')
    if not isinstance(conf, dict):
        raise BackupError('Manifest is missing the tree configuration')
    page_size = int(conf['page_size'])
    roots = _root_pages_of_manifest(manifest)
    backup_id = _backup_id_from_hex(manifest['backup_id'])
    base_backup_id = _backup_id_from_hex(manifest['base_backup_id'])

    # Read all frames before touching the standby: a corrupt increment must
    # never leave a partial write behind.
    changed_pages = dict()
    for page, data in _iter_page_frames(
            os.path.join(incremental_backup_dir, PAGES_NAME), page_size):
        if page == 0:
            raise BackupError('Increment data must not override page 0')
        changed_pages[page] = data

    tree = _open_standby(path, conf)
    try:
        mem = tree._mem
        # Configuration embedded in the standby's own metadata must match
        if (mem._tree_conf.page_size != page_size or
                mem._tree_conf.order != conf['order'] or
                mem._tree_conf.key_size != conf['key_size'] or
                mem._tree_conf.value_size != conf['value_size']):
            raise BackupMismatchError(
                'Standby tree configuration does not match the increment')

        current_id = mem.backup_id
        if current_id == backup_id:
            # Idempotent retry of an already completed application
            return manifest
        if current_id != base_backup_id:
            raise BackupMismatchError(
                'Increment base {} does not match standby state {}'.format(
                    manifest['base_backup_id'],
                    current_id.hex() if current_id is not None else '<none>'))

        with mem.write_transaction:
            for page, data in changed_pages.items():
                mem.set_raw_page(page, data)
            # Roots and identity land in a single metadata write, so the
            # commit exposes the target trees and the target identity
            # atomically
            mem.set_backup_id(backup_id, roots=roots)
        # Merge the committed frames straight into the database file so the
        # durable standby stays a self-contained database file.
        tree.checkpoint()
    finally:
        tree.close()
    return manifest
