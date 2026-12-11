"""A grouped pair of LSM-DB databases with atomic cross-database moves.

The two member databases (``work`` and ``archive``) share one monotonic
sequence space and one group commit log.  Every committed transaction is a
single sequence number whose effects on *both* databases become visible
atomically, which is what makes a range move an all-or-nothing operation
instead of the "write archive first, delete source later" sequence that can
leave the same records readable in both places after a crash.

Concurrency model
-----------------
* Each group directory has an exclusive ``flock`` gate held for the short
  commit critical section (sequence allocation, WAL append, in-memory apply).
* Read transactions register a snapshot sequence in a cross-process registry;
  compaction never removes a version a live snapshot can still reach.
* A range move is optimistic: it scans without blocking writers, then
  revalidates the touched ranges under the commit lock.  Writers keep working
  on out-of-range keys the whole time; an in-range write that races a move
  gets :class:`~lsm_group.errors.RetryableConflict` and is retried by the
  caller, so every confirmed result has a serial explanation.
"""

import json
import os
import threading
import time
import uuid
from contextlib import contextmanager

from ._fail import failpoint
from ._frame import (
    KIND_CODE_BIND,
    KIND_CODE_RELEASE,
    KIND_COMMIT,
    decode_code_bind,
    decode_code_release,
    decode_commit_payload,
    encode_commit,
    encode_frame,
    iter_frames,
)
from ._io import AppendLog, atomic_write
from ._lock import FileLock, SnapshotRegistry
from .code_index import (
    CODE_SIZE,
    PHASE_BUILDING,
    PHASE_ENABLED,
    CodeHit,
    CodeIndex,
)
from .errors import (
    ClosedError,
    Conflict,
    IndexConflict,
    IndexNotEnabled,
    RetryableConflict,
)
from .storage import Database

WORK = "work"
ARCHIVE = "archive"
_DB_IDS = {WORK: 1, ARCHIVE: 2}

# Maximum optimistic retries before a racing move gives up to the caller.
MAX_MOVE_RETRIES = 50


class _CrashAtCommit(RuntimeError):
    """Internal signal: a fail point asks us to die right after a durable
    commit marker.  It must never escape the public API."""


def now_ms():
    return int(time.time() * 1000)


class _Fingerprint:
    """Compact identity of the current readable state of one key range."""

    __slots__ = ("entries",)

    def __init__(self, entries):
        self.entries = entries  # list of (key, seq, expires_at) sorted

    def __eq__(self, other):
        return self.entries == other.entries

    def __hash__(self):
        return hash(tuple(self.entries))


class ReadTransaction:
    """A consistent read-only view over both databases.

    Both member views are frozen at the same group commit sequence, so point
    lookups and ordered range scans always show a complete before-move or
    after-move picture, never a half-applied one.  Time is frozen too, which
    keeps TTL expiry stable for the life of the transaction.
    """

    def __init__(self, group):
        self._group = group
        self._closed = False
        with group._locked():
            group._refresh_locked()
            self.seq = group._last_seq
            self.read_time_ms = group._time_fn()
            self.token, self._lock_fh = group._snapshots.register(self.seq)
        self.views = {
            name: SnapshotView(db, self.seq, self.read_time_ms)
            for name, db in group._dbs.items()
        }

    @property
    def work(self):
        return self.views[WORK]

    @property
    def archive(self):
        return self.views[ARCHIVE]

    def find_by_code(self, code, default=None):
        """Resolve a 16-byte device code inside this frozen snapshot.

        Returns a :class:`~lsm_group.code_index.CodeHit` of
        ``(db_name, record_key, original_value)`` for the unique record that
        currently owns *code*, or *default* when the code is not bound at this
        snapshot sequence.  The resolved record is then read through this same
        snapshot, so the result is exactly what a key-based read of the
        returned member and key returns -- including TTL filtering and moves
        that changed only the owning database.

        Raises :class:`~lsm_group.errors.IndexNotEnabled` when the group's
        code index was never enabled (or an earlier enable had been rolled
        back because of duplicates).
        """
        group = self._group
        if not group._index.enabled:
            raise IndexNotEnabled(
                "the unique device-code index is not enabled for this group")
        code = bytes(code)
        if len(code) != CODE_SIZE:
            raise ValueError(
                "device code must be exactly %d bytes, got %d"
                % (CODE_SIZE, len(code)))
        location = group._index.resolve(code, self.seq)
        if location is None:
            return default
        db_id, key = location
        db_name = group._db_name(db_id)
        value = self.views[db_name].get(key)
        if value is None:
            # A release at or below this snapshot would have made resolve()
            # return None; this branch only guards an expiring edge record.
            return default
        return CodeHit(db_name, key, value)

    def close(self):
        if self._closed:
            return
        self._closed = True
        self._group._snapshots.unregister(self.token, self._lock_fh)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def __del__(self):  # pragma: no cover - best effort only
        try:
            self.close()
        except Exception:
            pass


class SnapshotView:
    """Point and ordered-range reads of one database at one sequence."""

    def __init__(self, db, seq, read_time_ms):
        self._db = db
        self._seq = seq
        self._now = read_time_ms

    # -- version resolution -----------------------------------------------

    def _visible_version(self, key):
        """Newest version at or below the snapshot sequence that is live."""
        for version in reversed(self._db.chain(key)):
            if version.seq > self._seq:
                continue
            if version.expires_at and version.expires_at <= self._now:
                continue
            if version.is_tombstone:
                return None
            return version
        return None

    def get(self, key, default=None):
        version = self._visible_version(key)
        return default if version is None else version.value

    def __getitem__(self, key):
        version = self._visible_version(key)
        if version is None:
            raise KeyError(key)
        return version.value

    def __contains__(self, key):
        return self._visible_version(key) is not None

    def expire_at(self, key):
        """Return ``(absolute_deadline_ms, remaining_ms)`` for a live key.

        Mirrors the single-database convention: ``(0, -1)`` for a permanent
        key, ``None`` when no live value is visible at this snapshot.
        """
        version = self._visible_version(key)
        if version is None:
            return None
        if not version.expires_at:
            return 0, -1
        return version.expires_at, max(0, version.expires_at - self._now)

    # -- ordered traversal ------------------------------------------------

    def range(self, start=None, end=None):
        """Yield ``(key, value)`` for live keys in ``[start, end)``.

        ``None`` means an open bound.  Ordering is plain byte ordering.
        Expired values and tombstones at this snapshot are skipped.
        """
        for key in self._db.keys_sorted():
            if start is not None and key < start:
                continue
            if end is not None and key >= end:
                break
            version = self._visible_version(key)
            if version is not None:
                yield key, version.value

    def keys(self, start=None, end=None):
        for key, _ in self.range(start, end):
            yield key

    def items(self, start=None, end=None):
        return self.range(start, end)

    def __iter__(self):
        return self.range()


class _Intent:
    """On-disk record of an in-progress range move (for cross-process sync)."""

    def __init__(self, token, start, end, phase_seq, pid):
        self.token = token
        self.start = start
        self.end = end
        self.phase_seq = phase_seq
        self.pid = pid

    @classmethod
    def from_dict(cls, data):
        return cls(
            data["token"],
            bytes(data["start"]),
            bytes(data["end"]),
            data["phase_seq"],
            data["pid"],
        )

    def to_dict(self):
        return {
            "token": self.token,
            "start": list(self.start),
            "end": list(self.end),
            "phase_seq": self.phase_seq,
            "pid": self.pid,
        }

    def overlaps(self, start, end):
        return self.start < end and start < self.end


class DatabaseGroup:
    """Two cooperating LSM-DB files rooted in one directory.

    Parameters
    ----------
    path:
        Directory that contains (or will contain) the ``work/`` and
        ``archive/`` sub-databases and the group coordination files.
    time_fn:
        Injectable clock returning milliseconds since the epoch; defaults to
        wall-clock time and exists mainly for deterministic TTL tests.
    """

    def __init__(self, path, time_fn=now_ms):
        self.path = os.path.abspath(path)
        os.makedirs(self.path, exist_ok=True)
        self._time_fn = time_fn
        # flock serializes separate *processes*; within one process flock is
        # reentrant, so this mutex is what actually serializes commit
        # critical sections between threads (sequence allocation in
        # particular) and prevents two threads from sharing a sequence.
        self._commit_mutex = threading.Lock()
        self._lock = FileLock(os.path.join(self.path, "group.lock"))
        self._snapshots = SnapshotRegistry(self.path)
        self._group_wal = AppendLog(
            os.path.join(self.path, "txns.log"), "group.wal")
        self._intent_path = os.path.join(self.path, "move-intent.json")
        self._intent_lock = FileLock(
            os.path.join(self.path, "move-intent.lock"))

        self._dbs = {
            WORK: Database(os.path.join(self.path, WORK), _DB_IDS[WORK]),
            ARCHIVE: Database(
                os.path.join(self.path, ARCHIVE), _DB_IDS[ARCHIVE]),
        }
        self._index = CodeIndex(self.path, {
            db.id: db for db in self._dbs.values()})
        # Seam used by the online-enable tests: an ordinary group leaves this
        # as a no-op, so production behaviour never blocks inside an enable.
        self._index_build_hook = self._default_index_build_hook
        self._last_seq = 0
        self._committed_seqs = set()
        self._recover()

    # ------------------------------------------------------------------
    # recovery
    # ------------------------------------------------------------------

    def _recover(self):
        with self._locked():
            committed = {}  # seq -> members list
            data = self._group_wal.read()
            for kind, payload in iter_frames(data):
                if kind != KIND_COMMIT:
                    continue
                seq, members = decode_commit_payload(payload)
                committed[seq] = members
            self._committed_seqs = set(committed)
            self._last_seq = max(committed) if committed else 0

            for db in self._dbs.values():
                db._rebuild(self._committed_seqs)
                # Drop frames of transactions that never reached a commit
                # marker and any torn tail left by the crashed process.
                db.wal_rewrite_committed(self._committed_seqs)

            self._recover_index_locked()
            self._recover_intent_locked()
            self._snapshots.prune()

    def _recover_index_locked(self):
        """Load the code index, or discard a build that never confirmed."""
        phase, build_seq = self._index._read_state_file()
        if phase == PHASE_ENABLED:
            # Reconcile against the member databases, which are the authority
            # for what committed: this heals torn index frames as well as
            # member frames whose index mirror was the only survivor.
            self._index.rebuild_from_members(self._dbs, self._last_seq)
            return
        if phase == PHASE_BUILDING:
            # An enable whose publication point never became durable.  The
            # specification allows either "still disabled" or a complete index;
            # we keep it disabled, so no half-finished index answers a query.
            self._index.discard_unconfirmed_build()
            return
        # Absent: any stray frames belong to an aborted attempt; clean them.
        self._index.discard_unconfirmed_build()

    def _prune_index_log_locked(self):
        """Rewrite the index WAL keeping only committed, well-formed frames."""
        kept = bytearray()
        for kind, payload in iter_frames(self._index._log.read()):
            if kind == KIND_CODE_BIND:
                seq, _db_id, _code, _key = decode_code_bind(payload)
            elif kind == KIND_CODE_RELEASE:
                seq, _code = decode_code_release(payload)
            else:
                continue
            if seq in self._committed_seqs:
                kept += encode_frame(kind, payload)
        self._index._log.rewrite(bytes(kept))

    def _recover_intent_locked(self):
        intent = self._read_intent()
        if intent is None:
            return
        # A non-blocking attempt distinguishes a stale intent (its owner died
        # and the kernel released the flock) from a move genuinely in progress
        # in another live process, in which case the intent is left alone --
        # the commit marker is the only authority for data visibility anyway.
        if not self._intent_lock.try_acquire():
            return
        try:
            if self._read_intent() is not None:
                self._remove_intent_locked()
        finally:
            self._intent_lock.release()

    # ------------------------------------------------------------------
    # internal coordination helpers
    # ------------------------------------------------------------------

    @contextmanager
    def _locked(self):
        """Hold the in-process commit mutex and the cross-process flock.

        Storage helpers invoked while this is held must not try to lock
        again; they receive the group object and run under this context.
        """
        with self._commit_mutex:
            with self._lock:
                yield

    def _refresh_locked(self):
        """Load commits made by other processes (caller holds group lock)."""
        latest = self._last_seq
        new_commits = False
        for kind, payload in iter_frames(self._group_wal.read()):
            if kind != KIND_COMMIT:
                continue
            seq, members = decode_commit_payload(payload)
            if seq not in self._committed_seqs:
                self._committed_seqs.add(seq)
                new_commits = True
                latest = max(latest, seq)
        self._last_seq = latest
        for db in self._dbs.values():
            db.refresh(self._committed_seqs)
        self._index.refresh(self._committed_seqs)
        return new_commits

    def _read_intent(self):
        try:
            with open(self._intent_path, "rb") as fh:
                return _Intent.from_dict(json.loads(fh.read().decode("utf-8")))
        except (OSError, ValueError):
            return None

    def _write_intent_locked(self, intent):
        atomic_write(self._intent_path,
                     json.dumps(intent.to_dict()).encode("utf-8"))

    def _remove_intent_locked(self):
        try:
            os.unlink(self._intent_path)
        except OSError:
            pass

    def _check_intents(self, start, end):
        intent = self._read_intent()
        if intent is not None and intent.overlaps(start, end):
            raise RetryableConflict(
                "range [%r, %r) overlaps an in-progress range move"
                % (start, end))    # ------------------------------------------------------------------
    # ordinary single-database writes
    # ------------------------------------------------------------------

    def put(self, db_name, key, value, ttl_ms=0):
        """Commit a single key/value write to one member database."""
        self._commit_batch(db_name, [(key, value, ttl_ms)])

    def put_many(self, db_name, items, ttl_ms=0):
        """Commit several key/value pairs to one member as a single
        transaction.

        ``items`` is an iterable of ``(key, value)`` pairs (or
        ``(key, value, per_item_ttl_ms)`` triples; a per-item TTL overrides
        the shared *ttl_ms*).  The whole batch gets one commit sequence and
        one code-uniqueness check, which is what makes bulk loading a large
        archive practical while keeping the index invariant intact.
        """
        ops = []
        for item in items:
            if len(item) == 2:
                key, value = item
                ops.append((key, value, ttl_ms))
            else:
                key, value, item_ttl = item
                ops.append((key, value, item_ttl))
        return self._commit_batch(db_name, ops)

    def delete_many(self, db_name, keys):
        """Commit several tombstones as one transaction."""
        return self._commit_batch(db_name, [(key, None, 0) for key in keys])

    def delete(self, db_name, key):
        """Commit a tombstone; deleting a missing/expired key is harmless."""
        self._commit_batch(db_name, [(key, None, 0)])

    def _commit_batch(self, db_name, ops):
        if db_name not in self._dbs:
            raise KeyError("unknown database %r" % db_name)
        if not ops:
            return None
        # Reject writes that would race a move currently scanning this key.
        # The interval covers every key in the batch under byte ordering;
        # writes to keys outside every move range pass straight through.
        lo = min(op[0] for op in ops)
        hi = max(op[0] for op in ops)
        with self._locked():
            self._refresh_locked()
            self._check_intents(lo, hi + b"\x00")
            try:
                return self._commit_locked(db_name, ops)
            except _CrashAtCommit:
                from ._fail import InjectedFault
                raise InjectedFault(
                    "simulated crash after durable commit")

    def _commit_locked(self, db_name, ops):
        db = self._dbs[db_name]
        seq = self._last_seq + 1
        commit_time = self._time_fn()
        prepared = []
        for key, value, ttl_ms in ops:
            expires_at = commit_time + ttl_ms if ttl_ms and ttl_ms > 0 else 0
            prepared.append((key, None if value is None else bytes(value),
                             expires_at))

        # Unique-code enforcement happens before anything is made durable: a
        # rejected batch must leave no archive frame and no occupied code.
        index_frames = []
        if self._index.active:
            index_frames = self._index.derive_put_frames(db.id, seq, prepared)

        # 1) durable per-database WAL (torn frames are ignored on recovery);
        # the whole batch lands under one fsync.
        db.wal_append_batch(
            [(seq, expires_at, key, value)
             for key, value, expires_at in prepared])
        # 1b) index frames are durable before the group commit marker, so the
        # visibility point always covers both the record and its code binding.
        self._index.append_frames_batch(index_frames)
        # 2) group commit marker is the atomic visibility point
        members = [(db.id, len(ops))]
        self._group_wal.append(encode_commit(seq, members), sync=True)
        if failpoint("commit.post_marker"):
            raise _CrashAtCommit()
        # 3) publish in memory
        for key, value, expires_at in prepared:
            db.apply(seq, expires_at, key, value)
        self._index.apply_frames(index_frames)
        self._last_seq = seq
        self._committed_seqs.add(seq)
        return seq

    # ------------------------------------------------------------------
    # atomic range move
    # ------------------------------------------------------------------

    def move_range(self, start, end):
        """Atomically move every readable key in ``[start, end)``.

        After a successful commit all readable work-side key/value pairs whose
        keys fall in the byte-ordered half-open interval are owned by the
        archive database (with their original expiration deadlines), and the
        work database no longer exposes them.  If the archive already holds a
        readable value for any key being moved, :class:`Conflict` is raised
        and neither database changes.  A concurrent overlapping write may
        produce :class:`RetryableConflict`; the whole move is retried
        internally until it succeeds or the retry budget is exhausted.
        """
        start = bytes(start)
        end = bytes(end)
        if start >= end:
            return 0
        with self._intent_lock:
            for attempt in range(MAX_MOVE_RETRIES):
                try:
                    return self._move_attempt(start, end)
                except _CrashAtCommit:
                    # The commit is durable already; in the crash tests the
                    # process actually exits here, so surface the fault.
                    from ._fail import InjectedFault
                    raise InjectedFault(
                        "simulated crash after durable move commit")
                except RetryableConflict:
                    if attempt == MAX_MOVE_RETRIES - 1:
                        raise
            return 0  # unreachable

    def _fingerprint(self, db_name, start, end, seq):
        entries = []
        db = self._dbs[db_name]
        for key in db.keys_sorted():
            if key < start:
                continue
            if key >= end:
                break
            chain = db.chain(key)
            newest = None
            for version in reversed(chain):
                if version.seq <= seq:
                    newest = version
                    break
            if newest is None:
                entries.append((key, 0, 0))
            else:
                entries.append((key, newest.seq, newest.expires_at or 0))
        return _Fingerprint(entries)

    def _move_attempt(self, start, end):
        # ---- phase A: scan without blocking ordinary writers -------------
        with self._locked():
            self._refresh_locked()
            scan_seq = self._last_seq
            work_fp = self._fingerprint(WORK, start, end, scan_seq)
            archive_fp = self._fingerprint(ARCHIVE, start, end, scan_seq)

        # Collect the readable work-side records at the scan point.  An
        # archive-side hit only conflicts when the work side still owns a
        # readable copy of the same key: a second move of an already-archived
        # interval moves nothing instead of failing.
        snapshot = ReadTransaction(self)
        try:
            records = list(snapshot.work.range(start, end))
            archive_hits = [
                key for key, _ in snapshot.archive.range(start, end)
                if key in snapshot.work]
        finally:
            snapshot.close()

        if archive_hits:
            # Archive conflict: the specification demands no changes at all.
            raise Conflict(
                "archive already contains %d key(s) in [%r, %r)"
                % (len(archive_hits), start, end))

        intent = _Intent(uuid.uuid4().hex, start, end, scan_seq, os.getpid())
        with self._locked():
            self._refresh_locked()
            self._write_intent_locked(intent)

        # Test hook: a concurrent writer can be scheduled between the scan and
        # the commit phase.  ``_run_hook`` is overridable in-process even when
        # no environment command is configured (used by the unit tests).
        hook = os.environ.get("LSM_MOVE_HOOK")
        if hook or self._run_hook is not DatabaseGroup._run_hook:
            self._run_hook(hook or "")

        # ---- phase B: revalidate and commit under the group lock --------
        with self._locked():
            self._refresh_locked()
            cur_seq = self._last_seq
            if self._fingerprint(WORK, start, end, cur_seq) != work_fp or \
                    self._fingerprint(
                        ARCHIVE, start, end, cur_seq) != archive_fp:
                self._remove_intent_locked()
                raise RetryableConflict(
                    "range [%r, %r) changed while the move was scanning"
                    % (start, end))

            # Re-derive payloads from version chains (single source of truth)
            # and perform the archive conflict check against live data.  The
            # fingerprint comparison above already proves the archive range
            # did not change since the scan, where archive hits were checked,
            # but keep the explicit check as defence in depth.
            work_db = self._dbs[WORK]
            archive_db = self._dbs[ARCHIVE]
            move_ops = []  # (key, value, expires_at)
            read_now = self._time_fn()
            for key, _value in records:
                latest = work_db.latest(key)
                if latest is None or latest.is_tombstone:
                    continue
                if self._is_live(archive_db, key, read_now):
                    # Reachable only when an archive value appeared in the
                    # tiny window not covered by the fingerprint check; treat
                    # it as the same no-side-effects archive conflict.
                    self._remove_intent_locked()
                    raise Conflict(
                        "archive already contains key %r" % (key,))
                move_ops.append((key, latest.value, latest.expires_at))

            seq = cur_seq + 1
            # Unique-code check for the move, again before any durable write.
            index_frames = []
            if self._index.active:
                index_frames = self._index.derive_move_frames(
                    seq, move_ops, archive_db.id)
            # Archive puts first; both WALs (each one fsynced batch) land
            # before the single group commit marker that makes the whole move
            # visible.
            archive_db.wal_append_batch(
                [(seq, expires_at, key, value)
                 for key, value, expires_at in move_ops])
            work_db.wal_append_batch(
                [(seq, expires_at, key, None)
                 for key, _value, expires_at in move_ops])
            self._index.append_frames_batch(index_frames)
            members = [
                (archive_db.id, len(move_ops)),
                (work_db.id, len(move_ops)),
            ]
            self._group_wal.append(encode_commit(seq, members), sync=True)
            if failpoint("move.post_marker"):
                # Simulated crash at the commit point: the marker and both
                # WALs are durable, so recovery completes the move; the stale
                # intent file is discarded on reopen.
                raise _CrashAtCommit()

            for key, value, expires_at in move_ops:
                archive_db.apply(seq, expires_at, key, value)
            for key, _value, expires_at in move_ops:
                work_db.apply(seq, expires_at, key, None)
            self._index.apply_frames(index_frames)
            self._last_seq = seq
            self._committed_seqs.add(seq)
            self._remove_intent_locked()
            return len(move_ops)

    @staticmethod
    def _is_live(db, key, read_time_ms):
        """True when *key* has a readable value: not a tombstone and not past
        its absolute deadline at *read_time_ms*."""
        version = db.latest(key)
        if version is None or version.is_tombstone:
            return False
        return not version.expires_at or version.expires_at > read_time_ms

    def _db_name(self, db_id):
        for name, db in self._dbs.items():
            if db.id == db_id:
                return name
        raise KeyError("unknown database id %r" % (db_id,))

    def _run_hook(self, command):
        import subprocess
        subprocess.run(command, shell=True, check=False,
                       cwd=self.path)

    # ------------------------------------------------------------------
    # reads
    # ------------------------------------------------------------------

    def read_transaction(self):
        self._check_open()
        return ReadTransaction(self)

    def get(self, db_name, key, default=None):
        """Fresh-snapshot point read (convenience wrapper).

        Opening the read transaction takes the group lock and refreshes this
        handle first, so writes committed by other processes are visible.
        """
        with self.read_transaction() as txn:
            return txn.views[db_name].get(key, default)

    def range(self, db_name, start=None, end=None):
        with self.read_transaction() as txn:
            return list(txn.views[db_name].range(start, end))

    # ------------------------------------------------------------------
    # unique device-code index
    # ------------------------------------------------------------------

    def code_index_enabled(self):
        """Whether the unique device-code index currently answers queries."""
        return self._index.enabled

    def enable_code_index(self):
        """Enable the unique 16-byte device-code index for this group.

        The index can be switched on at any time, including for a group that
        already holds a large permanent archive, while other processes keep
        committing.  The operation runs in three phases:

        1. under the group lock, a full scan writes a checksummed *base* of
           every permanent record visible at the scan sequence;
        2. the lock is released and other processes keep committing; when it
           is taken again the scan-to-publish gap is replayed into the index
           WAL and the state flips to ``building``: from that instant every
           new commit is mirrored into the index and code uniqueness is
           enforced;
        3. a final locked phase atomically publishes ``enabled`` (or reports
           :class:`IndexConflict` and rolls the group back to disabled when a
           duplicate code still exists).

        Enabling an already enabled group is a cheap no-op.  A duplicate in
        the pre-existing data changes nothing: confirmed records stay fully
        readable and the conflict names every colliding code so it can be
        corrected, after which this method may be called again.
        """
        self._check_open()

        # ---- phase 1: full scan and durable base (lock held briefly) ------
        with self._locked():
            self._refresh_locked()
            if self._index.enabled:
                return {"phase": PHASE_ENABLED,
                        "indexed": self._index_size()}
            if self._index.phase == PHASE_BUILDING:
                raise Conflict(
                    "a device-code index build is already in progress")
            scan_seq = self._last_seq
            self._index.write_base(
                self._index.build_base_blob(self._dbs, scan_seq))

        # Lock released: ordinary writers in other processes (and threads) can
        # commit while the base is already durable.  The seam exists so tests
        # can park an enable inside this window deterministically; production
        # configuration makes it a no-op.
        self._index_build_hook()

        # ---- phases 2+3: catch up the gap, guard, then publish -------------
        with self._locked():
            self._refresh_locked()
            if self._index.phase == PHASE_BUILDING:
                # Another process started a build while the lock was free; do
                # not clobber its state files.
                if self._index.enabled:
                    return {"phase": PHASE_ENABLED,
                            "indexed": self._index_size()}
                raise Conflict(
                    "a device-code index build is already in progress")
            return self._finish_index_build_locked(scan_seq)

    def _finish_index_build_locked(self, scan_seq):
        # Reconstruct the index effects of everything committed while the
        # base scan was unlocked, straight from the member version chains.
        cur_seq = self._last_seq
        catchup = self._index.derive_catchup_frames(
            self._dbs, scan_seq, cur_seq)
        self._index.append_frames_batch(catchup)
        self._index.chains = {}
        self._index.load()  # base + catch-up; phase still absent on disk
        self._index._write_state_file(PHASE_BUILDING, cur_seq)
        self._index.phase = PHASE_BUILDING
        self._index.build_seq = cur_seq

        # ---- phase 3: publish or report duplicates ------------------------
        return self._publish_index_locked()

    def _publish_index_locked(self):
        self._refresh_locked()
        cur_seq = self._last_seq
        duplicates = self._index.find_duplicates(self._dbs, cur_seq)
        if duplicates:
            # Roll the whole enable back: no state file, no base, no index
            # frames, so the group is exactly as it was and records remain
            # readable through the ordinary key-based views.
            details = sorted(
                (code, [tuple(loc) for loc in locs])
                for code, locs in duplicates.items())
            self._index.discard_unconfirmed_build()
            raise IndexConflict(
                "%d duplicate device code(s) block index enablement: %r"
                % (len(details), details))

        self._index._write_state_file(PHASE_ENABLED, cur_seq)
        self._index.phase = PHASE_ENABLED
        self._index.build_seq = cur_seq
        self._prune_index_log_locked()
        return {"phase": PHASE_ENABLED, "indexed": self._index_size()}

    def _index_size(self):
        return sum(
            1 for chain in self._index.chains.values()
            if chain and chain[-1].kind == KIND_CODE_BIND)

    def _default_index_build_hook(self):
        command = os.environ.get("LSM_INDEX_HOOK")
        if not command:
            return
        import subprocess
        subprocess.run(command, shell=True, check=False)

    def find_by_code(self, code, default=None):
        """Fresh-snapshot code lookup; convenience wrapper around a read
        transaction.  Raises :class:`IndexNotEnabled` if the index is off."""
        with self.read_transaction() as txn:
            return txn.find_by_code(code, default)

    # ------------------------------------------------------------------
    # maintenance
    # ------------------------------------------------------------------

    def flush(self, db_name=None):
        """Flush memtable versions of one (or both) databases into SSTs."""
        self._check_open()
        names = [db_name] if db_name else [WORK, ARCHIVE]
        result = {}
        with self._locked():
            self._refresh_locked()
            for name in names:
                result[name] = self._dbs[name].flush()
        return result

    def compact(self, db_name=None):
        """Rewrite sorted segments, reclaiming space and dropping dead
        versions while preserving every live read snapshot."""
        self._check_open()
        names = [db_name] if db_name else [WORK, ARCHIVE]
        with self._locked():
            self._refresh_locked()
            entries = self._snapshots.prune()
            oldest = min(e["seq"] for e in entries) if entries else None
            result = {}
            for name in names:
                result[name] = self._dbs[name].compact(
                    oldest, self._committed_seqs)
            return result

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------

    @property
    def is_open(self):
        return getattr(self, "_open", True)

    def _check_open(self):
        if not self.is_open:
            raise ClosedError("database group is closed")

    def close(self):
        if not self.is_open:
            return
        self._open = False
        # Each Database's AppendLog drops its reference; shared WAL fds are
        # closed only once no handle in this process still references them.
        for db in self._dbs.values():
            db.close()
        self._index.close()
        self._group_wal.close()
        self._lock.close()
        self._intent_lock.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
