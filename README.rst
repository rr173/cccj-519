Bplustree
=========

.. image:: https://travis-ci.org/NicolasLM/bplustree.svg?branch=master
    :target: https://travis-ci.org/NicolasLM/bplustree
.. image:: https://coveralls.io/repos/github/NicolasLM/bplustree/badge.svg?branch=master
    :target: https://coveralls.io/github/NicolasLM/bplustree?branch=master

An on-disk B+tree for Python 3.

It feels like a dict, but stored on disk. When to use it?

- When the data to store does not fit in memory
- When the data needs to be persisted
- When keeping the keys in order is important

This project is under development: the format of the file may change between
versions. Do not use as your primary source of data.

Quickstart
----------

Install Bplustree with pip::

   pip install bplustree

Create a B+tree index stored on a file and use it with:

.. code:: python

    >>> from bplustree import BPlusTree
    >>> tree = BPlusTree('/tmp/bplustree.db', order=50)
    >>> tree[1] = b'foo'
    >>> tree[2] = b'bar'
    >>> tree[1]
    b'foo'
    >>> tree.get(3)
    >>> tree.close()

Keys and values
---------------

Keys must have a natural order and must be serializable to bytes. Some default
serializers for the most common types are provided. For example to index UUIDs:

.. code:: python

    >>> import uuid
    >>> from bplustree import BPlusTree, UUIDSerializer
    >>> tree = BPlusTree('/tmp/bplustree.db', serializer=UUIDSerializer(), key_size=16)
    >>> tree.insert(uuid.uuid1(), b'foo')
    >>> list(tree.keys())
    [UUID('48f2553c-de23-4d20-95bf-6972a89f3bc0')]

Values on the other hand are always bytes. They can be of arbitrary length,
the parameter ``value_size=128`` defines the upper bound of value sizes that
can be stored in the tree itself. Values exceeding this limit are stored in
overflow pages. Each overflowing value occupies at least a full page.

Iterating
---------

Since keys are kept in order, it is very efficient to retrieve elements in
order:

.. code:: python

    >>> for i in tree:
    ...     print(i)
    ...
    1
    2
    >>> for key, value in tree.items():
    ...     print(key, value)
    ...
    1 b'foo'
    2 b'bar'

It is also possible to iterate over a subset of the tree by giving a Python
slice:

.. code:: python

    >>> for key, value in tree.items(slice(start=0, stop=10)):
    ...     print(key, value)
    ...
    1 b'foo'
    2 b'bar'

Both methods use a generator so they don't require loading the whole content
in memory, but copying a slice of the tree into a dict is also possible:

.. code:: python

    >>> tree[0:10]
    {1: b'foo', 2: b'bar'}


Concurrency
-----------

The tree is thread-safe, it follows the multiple readers/single writer pattern.

It is safe to:

- Share an instance of a ``BPlusTree`` between multiple threads

It is NOT safe to:

- Share an instance of a ``BPlusTree`` between multiple processes
- Create multiple instances of ``BPlusTree`` pointing to the same file

Durability
----------

A write-ahead log (WAL) is used to ensure that the data is safe. All changes
made to the tree are appended to the WAL and only merged into the tree in an
operation called a checkpoint, usually when the tree is closed. This approach
is heavily inspired by other databases like SQLite.

If tree doesn't get closed properly (power outage, process killed...) the WAL
file is merged the next time the tree is opened.

Barcode registry
---------------

On top of the regular integer keys, a tree can persistently register barcodes
(case-sensitive non-empty ASCII strings) to its keys and answer scan queries:

.. code:: python

    >>> tree.submit_batch([{'sample': 17, 'barcode': 'A014'}])
    >>> tree.scan('A014')
    (17, b'foo')
    >>> with tree.snapshot() as snap:
    ...     snap.scan('A014')   # consistent read transaction

Batches of register/rebind/unbind operations (optionally with content
replacements) are applied atomically, conflicts are judged on the final
ownership of the whole batch so two samples can swap barcodes in one batch,
and read transactions keep seeing the state of the tree as of when they were
opened, even across checkpoints. See ``docs/BARCODE_REGISTRY.md`` for the
full API and semantics.

Named quality-check drafts
--------------------------

Reopenable named drafts let a worker try a correction in an isolated
workspace before publishing it to the live library:

.. code:: python

    tree = BPlusTree('/data/samples.db', order=50, value_size=32)
    draft = tree.create_draft('night-shift-1')  # unique name, starts now
    draft.submit_batch([{'sample': 17, 'barcode': 'A014',
                         'content': b'corrected body'}])
    draft.scan('A014')        # (17, b'corrected body') -- draft view
    draft.get(29)             # creation-time body for untouched samples

    # After a restart the same draft is opened by name and keeps its edits;
    # publishing is atomic, conflict-checked and idempotent:
    draft = tree.open_draft('night-shift-1')
    result = draft.publish()  # only samples differing from creation merge
    draft.publish() == result # the original result is returned again

Drafts are persisted under ``<database>.drafts/`` as small delta databases
plus durable creation-baseline pre-image segments, so other drafts and later
online changes never alter a draft's view and the extra disk footprint stays
bounded by actual churn (the verified 8192-sample / two-draft scenario peaks
at about +4.5 MiB against a 32 MiB budget). Publishing rejects samples that
were successfully changed online after draft creation (even if reverted) and
barcode contention with online samples outside the publish; failures leave
both the library and the draft unchanged. See ``docs/DRAFTS.md`` for the full
API, crash-recovery semantics and rerunnable verification
(``pytest tests/test_drafts.py tests/test_drafts_crash.py`` and
``python3 scripts/verify_drafts.py all``).

Commit-stream subscriptions
---------------------------

Two independent consumers, such as the reporting and archiving programs, can
each register a named subscription and redeliver every effective online
commit they have not confirmed yet, even when a sample was overwritten many
times while a subscriber was offline:

.. code:: python

    report = tree.register_subscription('report')
    archive = tree.register_subscription('archive')
    for record in report.pull(max_records=100):
        print(record.position)          # stable across checkpoints/restarts
        for change in record.changes:   # samples actually created/changed
            change.sample               # sample number
            change.content              # exact full content after the commit
            change.barcode              # None when unbound
        report.acknowledge(record.position)   # pulling never advances progress

Registration starts after every commit already visible; reopening the same
name resumes its own saved progress independently of every other subscriber.
Acknowledgements are cumulative, never go backwards and reject positions that
do not exist yet. New inserts and overwrites, batch inserts, online registry
batches and successful draft publishes all appear on the stream; rejected or
no-op operations, unpublished draft edits and repeated publishes of an already
published draft do not. A barcode swap of two samples in one batch is delivered
as a single commit. Confirmed event payloads are reclaimed into the page
freelist once every subscriber has confirmed them, so history stays bounded by
the slowest subscriber's lag: the verified 8-sample, 32 KiB, 128-round scenario
peaks at about +1.05 MiB against a 12 MiB budget. See
``docs/SUBSCRIPTIONS.md`` for the full API, crash-recovery semantics and
rerunnable verification (``pytest tests/test_subscriptions.py
tests/test_subscriptions_crash.py`` and
``python3 scripts/verify_subscriptions.py all``).

Backup and disaster recovery
----------------------------

A read transaction can be turned into a self-contained full backup while the
source library keeps serving writes, and a later read transaction can be turned
into a small increment built on that full backup:

.. code:: python

    from bplustree import (
        create_full_backup, create_incremental_backup,
        restore_full_backup, apply_incremental_backup,
    )

    with tree.snapshot() as snap:
        create_full_backup(snap, '/transfer/full')
    # the source keeps committing batches and merging its WAL ...
    with tree.snapshot() as later_snap:
        create_incremental_backup(
            later_snap, '/transfer/full', '/transfer/inc')

At the standby site, with no access to any source-side file::

    restore_full_backup('/transfer/full', '/standby/samples.db')
    apply_incremental_backup('/transfer/inc', '/standby/samples.db')

Backups only cover the online library: sample numbers, exact content bytes
(including overflow pages) and barcode ownerships, including later inserts,
content replacements, barcode swaps and unbindings. Drafts, subscriptions and
their progress are not delivered. A backup always reflects the exact state of
the read transaction it was built from; writes committed afterwards never enter
it. Each restored database carries the identity of its base backup, so an
increment built on a different full backup is rejected (``BackupMismatchError``)
before anything is written, leaving the standby fully openable and readable.
An increment is replayed in one WAL transaction: a crash with a partial WAL tail
or partially merged data pages reopens into either the complete base state or
the complete target state, confirmed increments survive the reopen, and
resubmitting the same increment is idempotent. In the verified 2048-sample /
32 KiB scenario (8 content replacements, one barcode swap, one unbind, one new
sample) the whole increment stays well below the 8 MiB budget, at about
0.35 MiB. See ``docs/BACKUP_RECOVERY.md`` for the full API and recovery
semantics, and rerun ``pytest tests/test_backup.py
tests/test_backup_crash.py`` or
``python3 scripts/verify_backup.py all``.

Performances
------------

Like any database, there are many knobs to finely tune the engine and get the
best performance out of it:

- ``order``, or branching factor, defines how many entries each node will hold
- ``page_size`` is the amount of bytes allocated to a node and the length of
  read and write operations. It is best to keep it close to the block size of
  the disk
- ``cache_size`` to keep frequently used nodes at hand. Big caches prevent the
  expensive operation of creating Python objects from raw pages but use more
  memory

Some advices to efficiently use the tree:

- Insert elements in ascending order if possible, prefer UUID v1 to UUID v4
- Insert in batch with ``tree.batch_insert(iterator)`` instead of using
  ``tree.insert()`` in a loop
- Let the tree iterate for you instead of using ``tree.get()`` in a loop
- Use ``tree.checkpoint()`` from time to time if you insert a lot, this will
  prevent the WAL from growing unbounded
- Use small keys and values, set their limit and overflow values accordingly
- Store the file and WAL on a fast disk

License
-------

MIT
