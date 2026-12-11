.. _api:

API Documentation
=================

.. py:module:: lsm

.. autoclass:: LSM
    :members:
      __init__,
      open,
      close,
      page_size,
      block_size,
      multiple_processes,
      readonly,
      write_safety,
      autoflush,
      autowork,
      automerge,
      autocheckpoint,
      mmap,
      transaction_log,
      pages_written,
      pages_read,
      checkpoint_size,
      tree_size,
      __enter__,
      insert,
      update,
      fetch,
      fetch_bulk,
      fetch_range,
      delete,
      delete_range,
      __getitem__,
      __setitem__,
      __delitem__,
      __contains__,
      __iter__,
      __reversed__,
      keys,
      values,
      flush,
      work,
      checkpoint,
      vacuum,
      expire_at,
      begin,
      commit,
      rollback,
      transaction,
      cursor,
      change_subscription


.. autoclass:: Cursor
    :members:
      open,
      close,
      __enter__,
      __iter__,
      compare,
      seek,
      is_valid,
      first,
      last,
      next,
      previous,
      fetch_until,
      fetch_range,
      key,
      value,
      keys,
      values


.. autoclass:: Transaction
    :members:
      commit,
      rollback


.. autoclass:: ChangeSubscription
    :members:
      close,
      position,
      pending,
      poll,
      ack,
      __enter__,
      __exit__


.. autoclass:: Change
    :members:
      key,
      value,
      op,
      expires_at,
      sequence,
      commit_sequence,
      range_end,
      is_delete,
      range_is_empty


Change feed and persistent subscriptions
----------------------------------------

Every committed transaction can be observed as a durable stream of changes
with :py:meth:`LSM.change_subscription`. Changes are reported in database
commit order, and all user writes made by one top-level transaction form one
complete batch (a tuple of :py:class:`Change` objects). Rolled-back writes are
never reported, and a reader never sees an uncommitted write or a partially
applied transaction.

.. code-block:: python

    with db.change_subscription('reports') as sub:
        while True:
            batch = sub.poll(timeout=5)
            if batch is None:
                break
            for change in batch:
                apply(change)          # change.op / .key / .value
            sub.ack(batch)             # durable acknowledgement

Semantics:

* **Durable and ordered.** Feed records are written in the same write-ahead
  log transaction as the data they describe, so they survive closing and
  re-opening the database (or process) exactly when the data does. Sequence
  numbers are allocated under the writer lock, so batches reflect global
  commit order even with several writer processes.
* **Complete batches.** A batch is only delivered once its transaction has
  committed. Recovery from an interrupted log/page write therefore yields
  only whole committed batches.
* **Acknowledgement.** :py:meth:`ChangeSubscription.ack` durably records the
  consumer's position (stored in the database). Unacknowledged batches are
  replayed after a reopen; acknowledged batches never reappear.
* **User writes only.** The feed reports the user value exactly as committed;
  a value written with a TTL is reported without its internal envelope, and
  its absolute deadline is exposed separately as ``expires_at``. Reads,
  expiry filtering and :py:meth:`LSM.vacuum` never fabricate user changes.

Feed and acknowledgement records live in a reserved keyspace at the very
bottom of the key range. They are invisible to every read API and cannot be
written directly. For a database opened in read-only mode, or with
``change_feed=False``, no feed records are produced.

Constants
---------

Seek methods, can be used when fetching records or slices.

``SEEK_EQ``
  The cursor is left at EOF (invalidated). A call to lsm_csr_valid()
  returns non-zero.

``SEEK_LE``
  The cursor is left pointing to the largest key in the database that
  is smaller than (pKey/nKey). If the database contains no keys smaller
  than (pKey/nKey), the cursor is left at EOF.

``SEEK_GE``
  The cursor is left pointing to the smallest key in the database that
  is larger than (pKey/nKey). If the database contains no keys larger
  than (pKey/nKey), the cursor is left at EOF.

If the fourth parameter is ``SEEK_LEFAST``, this function searches the
database in a similar manner to ``SEEK_LE``, with two differences:

Even if a key can be found (the cursor is not left at EOF), the
lsm_csr_value() function may not be used (attempts to do so return
LSM_MISUSE).

The key that the cursor is left pointing to may be one that has
been recently deleted from the database. In this case it is
guaranteed that the returned key is larger than any key currently
in the database that is less than or equal to (pKey/nKey).

``SEEK_LEFAST`` requests are intended to be used to allocate database
keys.

Used in calls to :py:meth:`LSM.set_safety`.

* ``SAFETY_OFF``
* ``SAFETY_NORMAL``
* ``SAFETY_FULL``

Per-record expiration (TTL)
----------------------------

Values may carry an expiration time. Pass a ``ttl_ms`` duration to
:py:meth:`LSM.insert` (or assign a ``(value, ttl_ms)`` tuple through the
dictionary API). The duration is measured from the instant the writing
transaction successfully commits, and is stored as an absolute timestamp, so it
remains valid across database close/reopen and is unaffected by later reads.

.. code-block:: python

    db['session'] = (b'payload', 5000)   # expires 5 s after commit
    db.insert('session', b'payload', ttl_ms=5000)
    db['permanent'] = b'payload'         # ttl_ms=0 (the default): never expires

Expiration semantics:

* At the start of a read transaction the current time is frozen. A value whose
  expiration time has passed by that instant is treated as if it never existed:
  point lookups raise ``KeyError``, ordered range reads and cursors skip it,
  and ``__contains__`` returns ``False``. The view of an open read transaction
  does not change as wall-clock time advances or as another process commits
  expiration cleanup.
* Overwriting a key always stores a brand new value with its own deadline. The
  previous record's expiration can never make the new value disappear early.
  Overwriting with a non-expiring value removes the deadline entirely.
* Deleting a key removes it regardless of any expiration.
* Rolling back a transaction discards every value and deadline written inside
  it; a partial deadline change is never persisted.
* Use :py:meth:`LSM.expire_at` to inspect a live key's absolute expiration and
  remaining lifetime.

Expired values are removed physically and their storage reclaimed by
:py:meth:`LSM.vacuum`, which is safe to run while other processes continue to
commit writes.
