"""Unique device-code index for a database group.

A repair bench receives the *device code* stamped on a nameplate while the
archive only knows the record key allocated by the collector.  The code is the
first 16 bytes of a permanent record's value; this module maintains a
group-wide unique index mapping each code to the member database and record
key that currently owns it.

Why a separate index instead of another keyspace in the member databases
-------------------------------------------------------------------------
The code is a *secondary* key spanning both databases, so it cannot reuse the
per-database version chains that primary keys live in.  The index is instead
a third, group-level structure with its own WAL, a compacted base file and a
small state file.  It is versioned by the same global commit sequence as the
member databases, which is what lets a read transaction resolve a code
against its frozen snapshot and get exactly the record the key-based view
shows.

Storage
-------
``code-index-state.json``
    ``{"phase": "absent"|"building"|"enabled", "build_seq": N}``.  The file is
    written atomically (temp file + fsync + rename); its mere durable
    presence in the ``enabled`` phase is the single publication point.
``code-index.base``
    Checksummed :data:`~lsm_group._frame.KIND_CODE_BIND` frames capturing the
    full permanent record set at the sequence where an online build started.
    A torn temp file is never renamed into this name.
``code-index.log``
    Append-only, checksummed frame log (binds and releases) mirroring every
    indexed record change after the base, each tagged with the original group
    commit sequence.  A torn tail is ignored on reopen exactly like the
    member WALs.

Crash model
-----------
* state ``enabled`` durable on reopen => the whole index is available: base
  plus every durable log frame reconstruct the committed chains;
* state missing or still ``building`` => an enable never confirmed; recovery
  discards the partial index and the group stays disabled (a later
  :meth:`~lsm_group.group.DatabaseGroup.enable_code_index` rebuilds it).  No
  unconfirmed index ever answers a query;
* every index frame is written *before* the transaction's group commit marker,
  so a marker visible after reopen always has its index effects visible too.
"""

import json
import os
from collections import namedtuple

from ._fail import InjectedFault, failpoint
from ._frame import (
    KIND_CODE_BIND,
    KIND_CODE_RELEASE,
    decode_code_bind,
    decode_code_release,
    encode_code_bind,
    encode_code_release,
    iter_frames,
)
from ._io import AppendLog, atomic_write, fsync_dir
from .errors import CodeConflict
#: Width, in bytes, of the device code prefix of a permanent value.
CODE_SIZE = 16

PHASE_ABSENT = "absent"
PHASE_BUILDING = "building"
PHASE_ENABLED = "enabled"

#: Result of a code lookup inside a read transaction.
CodeHit = namedtuple("CodeHit", ("db_name", "key", "value"))


class _CodeEvent(
        namedtuple("_CodeEvent", ("seq", "kind", "db_id", "key"))):
    """One indexed change.  ``kind`` is KIND_CODE_BIND/RELEASE."""


def device_code(value):
    """Return the device code carried by *value*, or ``None``.

    Only permanent (non-TTL) values at least :data:`CODE_SIZE` bytes long
    carry an indexable code; shorter and expiring records are invisible to
    the index.
    """
    if value is None or len(value) < CODE_SIZE:
        return None
    return bytes(value[:CODE_SIZE])


class CodeIndex:
    """Versioned code -> (database, key) index for one group directory."""

    def __init__(self, group_dir, db_by_id):
        self._dir = group_dir
        self._db_by_id = dict(db_by_id)
        self._state_path = os.path.join(group_dir, "code-index-state.json")
        self._base_path = os.path.join(group_dir, "code-index.base")
        self._log = AppendLog(
            os.path.join(group_dir, "code-index.log"), "index.wal")
        # code (bytes) -> list[_CodeEvent] in ascending sequence order
        self.chains = {}
        self.phase = PHASE_ABSENT
        self.build_seq = 0

    # ------------------------------------------------------------------
    # state file
    # ------------------------------------------------------------------

    def _read_state_file(self):
        try:
            with open(self._state_path, "rb") as fh:
                data = json.loads(fh.read().decode("utf-8"))
            return data["phase"], int(data.get("build_seq", 0))
        except (OSError, ValueError, KeyError):
            return PHASE_ABSENT, 0

    def _write_state_file(self, phase, build_seq=0):
        if failpoint("index.state.write"):
            raise InjectedFault(
                "simulated crash before the index state file became durable")
        if failpoint("index.state.publish") and phase == PHASE_ENABLED:
            raise InjectedFault(
                "simulated crash exactly while publishing the enabled state")
        atomic_write(self._state_path, json.dumps({
            "phase": phase,
            "build_seq": build_seq,
        }).encode("utf-8"))

    def _remove_state_file(self):
        try:
            os.unlink(self._state_path)
        except OSError:
            pass

    @property
    def active(self):
        """True when commits must be mirrored into the index."""
        return self.phase in (PHASE_BUILDING, PHASE_ENABLED)

    @property
    def enabled(self):
        return self.phase == PHASE_ENABLED

    # ------------------------------------------------------------------
    # base file and frame log
    # ------------------------------------------------------------------

    def write_base(self, blob):
        """Durably publish the build base via a temp file and rename."""
        tmp = self._base_path + ".tmp"
        if failpoint("index.base.write"):
            # Model a partially written data page: the temp file exists but is
            # truncated and is never renamed, so no reader can ever see it.
            with open(tmp, "wb") as fh:
                fh.write(blob[: max(1, len(blob) // 2)])
                fh.flush()
                os.fsync(fh.fileno())
            raise InjectedFault(
                "simulated crash while writing the index build base")
        with open(tmp, "wb") as fh:
            fh.write(blob)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._base_path)
        fsync_dir(self._dir)

    def _read_base(self):
        try:
            with open(self._base_path, "rb") as fh:
                return fh.read()
        except OSError:
            return b""

    def _remove_base(self):
        try:
            os.unlink(self._base_path)
        except OSError:
            pass
        try:
            os.unlink(self._base_path + ".tmp")
        except OSError:
            pass

    def append_frame(self, frame):
        self._log.append(frame, sync=True)

    def append_frames_batch(self, frames):
        """Append every frame of one transaction with a single fsync."""
        if frames:
            self._log.write_raw(b"".join(frames))

    def reset_log(self):
        self._log.rewrite(b"")

    def close(self):
        self._log.close()

    # ------------------------------------------------------------------
    # replay and in-memory application
    # ------------------------------------------------------------------

    def _apply_frame(self, kind, payload):
        if kind == KIND_CODE_BIND:
            seq, db_id, code, key = decode_code_bind(payload)
            self.chains.setdefault(code, []).append(
                _CodeEvent(seq, KIND_CODE_BIND, db_id, key))
        elif kind == KIND_CODE_RELEASE:
            seq, code = decode_code_release(payload)
            self.chains.setdefault(code, []).append(
                _CodeEvent(seq, KIND_CODE_RELEASE, 0, None))

    def _replay_into(self, data, chains, committed_seqs=None):
        for kind, payload in iter_frames(data):
            if kind == KIND_CODE_BIND:
                seq, db_id, code, key = decode_code_bind(payload)
                if committed_seqs is not None and seq not in committed_seqs:
                    continue
                chains.setdefault(code, []).append(
                    _CodeEvent(seq, KIND_CODE_BIND, db_id, key))
            elif kind == KIND_CODE_RELEASE:
                seq, code = decode_code_release(payload)
                if committed_seqs is not None and seq not in committed_seqs:
                    continue
                chains.setdefault(code, []).append(
                    _CodeEvent(seq, KIND_CODE_RELEASE, 0, None))

    def load(self, committed_seqs=None):
        """(Re)build the in-memory chains from the state file, base and log.

        Frames whose sequence never reached a group commit marker are ignored:
        the index WAL is written before the marker, so orphan frames from an
        aborted transaction must not become visible any more than their
        member-database counterparts do.
        """
        phase, build_seq = self._read_state_file()
        self.phase = phase
        self.build_seq = build_seq
        self.chains = {}
        if phase in (PHASE_BUILDING, PHASE_ENABLED):
            self._replay_into(
                self._read_base(), self.chains, committed_seqs)
            self._replay_into(
                self._log.read(), self.chains, committed_seqs)

    def discard_unconfirmed_build(self):
        """Recovery action for a build whose publication never confirmed."""
        self._remove_state_file()
        self._remove_base()
        self.reset_log()
        self.chains = {}
        self.phase = PHASE_ABSENT
        self.build_seq = 0

    def rebuild_from_members(self, dbs, seq):
        """Authoritative post-crash reconciliation from the member databases.

        After a reopen the member version chains (filtered by the group commit
        log) are the single source of truth for what actually committed.  An
        index frame whose write was torn, or a member frame lost while its
        index mirror survived, would otherwise let code lookups and key reads
        disagree; rebuilding every binding from the live permanent record tips
        makes the two read paths converge on exactly the same commit result.

        Read transactions cannot survive a process reopen, so no snapshot can
        ever need index history below *seq*; only the current tip per code is
        reconstructed.  The durable log is rewritten to the reconciled set and
        the build base is removed, leaving one self-contained snapshot.
        """
        chains = {}
        blob = bytearray()
        for db in dbs.values():
            for key, chain in db.chains.items():
                tip = None
                for version in reversed(chain):
                    if version.seq <= seq:
                        tip = version
                        break
                if tip is None or tip.is_tombstone or tip.expires_at:
                    continue
                code = device_code(tip.value)
                if code is None:
                    continue
                chains.setdefault(code, []).append(
                    _CodeEvent(tip.seq, KIND_CODE_BIND, db.id, key))
                blob += encode_code_bind(tip.seq, db.id, code, key)
        self.chains = chains
        self.phase = PHASE_ENABLED
        self.build_seq = seq
        self._log.rewrite(bytes(blob))
        self._remove_base()
        # Direct atomic write: the build-time fail points must not be able to
        # break recovery, which is itself the crash-repair path.
        atomic_write(self._state_path, json.dumps({
            "phase": PHASE_ENABLED,
            "build_seq": seq,
        }).encode("utf-8"))

    def refresh(self, committed_seqs=None):
        """Pick up state changes and log frames produced by other processes.

        Caller holds the group commit lock.  Returns True when the phase seen
        by this handle changed.
        """
        phase, build_seq = self._read_state_file()
        if phase != self.phase or build_seq != self.build_seq:
            self.load(committed_seqs)
            return True
        if not self.active:
            return False
        # Same phase: only new log frames can have appeared.
        before = sum(len(chain) for chain in self.chains.values())
        chains = {}
        self._replay_into(self._read_base(), chains, committed_seqs)
        self._replay_into(self._log.read(), chains, committed_seqs)
        after = sum(len(chain) for chain in chains.values())
        self.chains = chains
        return after != before

    # ------------------------------------------------------------------
    # snapshot reads
    # ------------------------------------------------------------------

    def resolve(self, code, seq):
        """Return ``(db_id, key)`` owning *code* at snapshot *seq*, or None."""
        for event in reversed(self.chains.get(code, ())):
            if event.seq > seq:
                continue
            if event.kind == KIND_CODE_RELEASE:
                return None
            return event.db_id, event.key
        return None

    # ------------------------------------------------------------------
    # frame derivation from committed record changes
    # ------------------------------------------------------------------

    def _tip_owner(self, code):
        """Current in-memory owner of *code*, independent of any snapshot."""
        chain = self.chains.get(code)
        if not chain:
            return None
        event = chain[-1]
        if event.kind == KIND_CODE_RELEASE:
            return None
        return event.db_id, event.key

    def derive_put_frames(self, db_id, seq, prepared_ops):
        """Mirror one ordinary put/delete batch.

        ``prepared_ops`` is an iterable of ``(key, value, expires_at)`` with
        ``value is None`` marking a tombstone.  Returns the checksummed index
        frames to write, ordered deterministically (releases before binds for
        a shared code, then by code).  Raises :class:`CodeConflict` before
        producing anything when the batch would make two records own one code.
        """
        # Collapse to the net effect per key while preserving batch order.
        net = {}
        order = []
        for key, value, expires_at in prepared_ops:
            if key not in net:
                order.append(key)
            net[key] = (value, expires_at or 0)

        frames = []          # (code, is_release, frame)
        pending = {}         # code -> (db_id, key) claimed inside this batch
        for key in order:
            value, expires_at = net[key]
            old_code = self._current_record_code(db_id, key)
            if value is None:
                new_code = None  # deletion
            elif expires_at:
                new_code = None  # expiring records are not indexed
            else:
                new_code = device_code(value)

            if old_code is not None and old_code != new_code:
                frames.append((old_code, True,
                               encode_code_release(seq, old_code)))
            if new_code is None:
                continue

            owner = self._tip_owner(new_code)
            if owner is not None and owner != (db_id, key):
                raise CodeConflict(
                    "device code %r is already owned by record %r in "
                    "database %d; rejecting record %r"
                    % (new_code, owner[1], owner[0], key))
            if new_code in pending and pending[new_code] != (db_id, key):
                raise CodeConflict(
                    "device code %r registered twice in one transaction"
                    % (new_code,))
            pending[new_code] = (db_id, key)
            if old_code != new_code:
                frames.append((new_code, False,
                               encode_code_bind(seq, db_id, new_code, key)))

        frames.sort(key=lambda item: (item[0], 0 if item[1] else 1))
        return [frame for _code, _is_release, frame in frames]

    def _current_record_code(self, db_id, key):
        """Code of the live permanent record that *key* currently holds."""
        db = self._db_by_id[db_id] if isinstance(db_id, int) else db_id
        version = db.latest(key)
        if version is None or version.is_tombstone or version.expires_at:
            return None
        return device_code(version.value)

    def derive_move_frames(self, seq, move_ops, archive_db_id):
        """Mirror an atomic work -> archive move.

        ``move_ops`` are the permanent-or-TTL records actually moving as
        ``(key, value, expires_at)``; the work-side tombstones of a move need
        no separate release because each moved record's release is emitted
        here.
        """
        frames = []
        for key, value, expires_at in sorted(move_ops):
            if expires_at:
                continue  # TTL records never entered the index
            code = device_code(value)
            if code is None:
                continue
            owner = self._tip_owner(code)
            if owner is not None and \
                    owner[0] == archive_db_id and owner[1] != key:
                raise CodeConflict(
                    "device code %r is already owned by archive record %r; "
                    "refusing to move record %r" % (code, owner[1], key))
            frames.append((code, True, encode_code_release(seq, code)))
            frames.append(
                (code, False,
                 encode_code_bind(seq, archive_db_id, code, key)))
        frames.sort(key=lambda item: (item[0], 0 if item[1] else 1))
        return [frame for _code, _is_release, frame in frames]

    def apply_frames(self, frames):
        """Apply freshly committed frames to the in-memory chains."""
        for frame in frames:
            for kind, payload in iter_frames(frame):
                self._apply_frame(kind, payload)

    # ------------------------------------------------------------------
    # full-scan helpers used by an online build
    # ------------------------------------------------------------------

    def scan_permanent(self, dbs, seq):
        """Return every live permanent record visible at *seq*.

        Result is a list of ``(db_id, key, version)`` sorted by
        ``(code, db_id, key)`` so base frames and duplicate reports are
        deterministic.  Only non-tombstone, non-expiring versions qualify:
        the index deliberately covers permanent archives alone.
        """
        rows = []
        for db in dbs.values():
            for key, chain in db.chains.items():
                tip = None
                for version in reversed(chain):
                    if version.seq <= seq:
                        tip = version
                        break
                if tip is None or tip.is_tombstone or tip.expires_at:
                    continue
                if device_code(tip.value) is None:
                    continue  # permanent but too short to carry a device code
                rows.append((db.id, key, tip))
        rows.sort(key=lambda row: (device_code(row[2].value), row[0], row[1]))
        return rows

    def build_base_blob(self, dbs, seq):
        """Encode the full permanent set at *seq* as bind frames."""
        blob = bytearray()
        for db_id, key, version in self.scan_permanent(dbs, seq):
            blob += encode_code_bind(
                version.seq, db_id, device_code(version.value), key)
        return bytes(blob)

    def find_duplicates(self, dbs, seq):
        """Return ``{code: [(db_id, key), ...]}`` for codes owned > once."""
        owners = {}
        for db_id, key, version in self.scan_permanent(dbs, seq):
            code = device_code(version.value)
            owners.setdefault(code, []).append((db_id, key))
        return {code: locs for code, locs in owners.items() if len(locs) > 1}

    # ------------------------------------------------------------------
    # online build: replaying the gap between base scan and publication
    # ------------------------------------------------------------------

    def derive_catchup_frames(self, dbs, since_seq, new_seq):
        """Reconstruct index effects of every commit in ``(since_seq,
        new_seq]`` straight from the member version chains.

        This is what lets an enable start from an unlocked full scan: records
        other processes commit while the base is being written are caught up
        here under the group lock before the building state is flipped on.
        The full per-key transition is derived -- including releases for
        deletions and code corrections -- so the built chains match what the
        online log would have produced, instead of leaking stale bindings.
        """
        frames = []
        for db in dbs.values():
            for key, chain in db.chains.items():
                versions = [v for v in chain
                            if since_seq < v.seq <= new_seq]
                if not versions:
                    continue
                # What the record looked like just before the gap: that owner
                # is the one the base already recorded (if any).
                previous = None
                for version in reversed(chain):
                    if version.seq <= since_seq:
                        previous = version
                        break
                old_code = (None if previous is None
                            or previous.is_tombstone
                            or previous.expires_at
                            else device_code(previous.value))
                for version in sorted(versions, key=lambda v: v.seq):
                    new_code = (
                        None if version.is_tombstone or version.expires_at
                        else device_code(version.value))
                    if old_code is not None and old_code != new_code:
                        frames.append((version.seq, True,
                                       encode_code_release(
                                           version.seq, old_code)))
                    if new_code is not None and new_code != old_code:
                        frames.append((version.seq, False,
                                       encode_code_bind(
                                           version.seq, db.id, new_code, key)))
                    old_code = new_code
        # Ordering by sequence keeps every per-code chain monotone; ties
        # (releases before binds at one sequence) are deterministic.
        frames.sort(key=lambda item: (item[0], 0 if item[1] else 1))
        return [frame for _seq, _is_release, frame in frames]
