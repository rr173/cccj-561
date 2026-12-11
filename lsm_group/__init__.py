"""Atomic, crash-safe range migration between a pair of local LSM-DB files.

The package groups two member databases -- the working database and the
archive database -- under one directory and gives them a shared commit log
and a single monotonic sequence space.  Its reason for existing is the
failure mode of the obvious "write the archive, then delete from the working
database" approach: after the first commit and before the second, the same
records are readable from both places, and a crash in that window makes the
duplication permanent.

A :class:`~lsm_group.group.DatabaseGroup.move_range` call instead commits
both halves as *one* cross-database transaction, so at every visible instant
each record is owned by exactly one side.

Guarantees
----------
* **Atomic move.** Given a byte-ordered half-open interval ``[start, end)``,
  after a successful move every readable working key in that interval lives
  in the archive and no longer appears in the working database; other keys
  are untouched.
* **Preserved deadlines.** Moved values keep their original absolute
  expiration time; the move never refreshes or clears a TTL.
* **Archive conflict aborts cleanly.** If the archive already holds any
  readable value for a key being moved, :class:`~lsm_group.errors.Conflict`
  is raised and neither database changes.
* **One snapshot over both views.** A read transaction freezes both
  databases at one sequence and one read time; point lookups and ordered
  range scans always see a complete pre-move or post-move picture.  Already
  open read transactions keep their original view on both sides.
* **Concurrent out-of-range work continues.** The move is optimistic and
  only conflicts with writers touching its interval.  Out-of-range commits
  to either database proceed while the move runs.  In-range races surface as
  :class:`~lsm_group.errors.RetryableConflict`; every confirmed result has a
  serial ordering.
* **Crash consistency.** Partially written WAL frames or data pages are
  detected by checksum and ignored.  A move whose commit marker survived is
  fully present after reopen; one whose marker did not survive is entirely
  absent.  Confirmed ordinary writes are never lost, and later compaction
  preserves the recovered ownership.
* **Unique device-code index.** A group can enable an index on the fixed
  16-byte code that prefixes every permanent value.  While enabled the code
  is unique across both databases, a code lookup inside a read transaction
  resolves to the owning member, record key and original value with exactly
  the transaction's key-based view, and correction/deletion/move update or
  release the binding correctly.  Online enablement tolerates concurrent
  commits and reports pre-existing duplicates without dropping any record;
  an unconfirmed build never answers a query and post-reopen reconciliation
  keeps code reads and key reads on the same commit result.

On-disk layout (inside the group directory)::

    group.lock          cross-process commit gate (flock)
    txns.log            group commit log: one marker per transaction
    move-intent.json    an in-progress range move (cleared on recovery)
    snapshots.json      registered read-transaction snapshots
    snaplocks/          per-snapshot liveness flock files
    work/wal.log        working database write-ahead log
    work/manifest.json  working database segment manifest
    work/*.sst          working database sorted, versioned segments
    archive/...         the same three artefacts for the archive

The implementation is pure Python and depends only on the standard library.
"""

from .errors import (
    ClosedError,
    CodeConflict,
    Conflict,
    CorruptionError,
    IndexConflict,
    IndexNotEnabled,
    LSMError,
    RetryableConflict,
    SnapshotUnavailable,
)
from .code_index import CODE_SIZE, CodeHit
from .group import ARCHIVE, WORK, DatabaseGroup, ReadTransaction, SnapshotView

__all__ = [
    "DatabaseGroup",
    "ReadTransaction",
    "SnapshotView",
    "WORK",
    "ARCHIVE",
    "CODE_SIZE",
    "CodeHit",
    "LSMError",
    "Conflict",
    "RetryableConflict",
    "CodeConflict",
    "IndexConflict",
    "IndexNotEnabled",
    "ClosedError",
    "CorruptionError",
    "SnapshotUnavailable",
]

__version__ = "0.1.0"
