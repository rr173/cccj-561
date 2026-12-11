# lsm_group — atomic migration between two local LSM-DB databases

`lsm_group` pairs a **working** database with an **archive** database and adds
one operation the two files cannot provide on their own: an *atomic* move of
a key range from the working database into the archive.

It is pure-Python, standard-library-only, and stores everything inside one
directory of ordinary files (write-ahead logs, checksummed frames, sorted
segments, a group commit log and a couple of coordination files).

## Why

The naive settlement routine does two independent commits:

1. write the settled records into the archive, then
2. delete those keys from the working database.

If the process exits between the two, every moved record is readable from
**both** databases after reopen. `lsm_group` makes the two halves a single
cross-database transaction: there is one commit point, so a record is owned
by exactly one side at every visible instant, including after a crash at any
point during the move.

## Quick start

```python
from lsm_group import DatabaseGroup, WORK, ARCHIVE, Conflict

group = DatabaseGroup("/var/lib/collector/settlement")

# Ordinary writes go to one named member database.
group.put(WORK, b"device-0001", b"payload", ttl_ms=90_000)
group.put(WORK, b"device-0002", b"payload")
group.put(ARCHIVE, b"older-device", b"payload")

# Atomically settle every readable key in the half-open range
# [b"device-0000", b"device-0100").  Returns the number moved.
moved = group.move_range(b"device-0000", b"device-0100")
```

After the call, `device-0001` and `device-0002` are readable only from the
archive, with their original expiration deadlines untouched, while anything
outside the range (including `older-device` and keys below/above the bounds)
is unchanged.

## Reading both databases as one snapshot

```python
with group.read_transaction() as txn:
    value = txn.work[b"device-0003"]            # point lookup
    for key, value in txn.archive.range(        # ordered half-open range
            b"device-0000", b"device-0200"):
        ...
    deadline, remaining_ms = txn.archive.expire_at(b"device-0001")
```

Both `txn.work` and `txn.archive` are frozen at the *same* commit sequence and
the same read time, so a scan always sees a complete pre-move or post-move
picture. A transaction opened before a move keeps its old view on both sides
until it closes.

## Conflicts and retries

* `lsm_group.Conflict` — the archive already has a readable value for a key
  the move wants to write. Nothing on either side changes; this is a
  definitive, application-level conflict (not a transient one).
* `lsm_group.RetryableConflict` — a concurrent writer changed a key inside
  the move's interval while the move was scanning. The move is retried
  internally up to a budget; ordinary writes that race an in-progress move
  get this exception and the application should retry the same write.
  Writes to keys strictly outside the move interval never conflict.

```python
from lsm_group import RetryableConflict

for attempt in range(100):
    try:
        group.put(WORK, key, value)
        break
    except RetryableConflict:
        time.sleep(0.01)
```

## Time-to-live

`put(..., ttl_ms=N)` stores an absolute deadline computed from the commit
time. Deadlines are properties of the record and travel with it through a
move unchanged; a moved record expires at the instant it would have expired
on the working side. A read transaction freezes the clock, so expiry never
changes halfway through a scan.

## Maintenance

`group.flush()` writes in-memory versions into sorted segment files;
`group.compact()` merges segments and reclaims space while preserving every
version a live read snapshot can still reach. Both are safe to run while
other processes keep committing, and can interleave freely with moves.

## Crash model

Every WAL frame carries a CRC. A torn final frame (a process or power loss
mid-write) fails the checksum and is ignored as a unit on reopen. The group
commit log records one marker per transaction; the marker is the sole
visibility point:

* marker durable on reopen ⇒ the whole transaction (both halves of a move)
  is visible;
* marker missing ⇒ any stray per-database frames are ignored, so the
  transaction is entirely absent.

Partially written sorted segments are temp files that are never referenced by
the manifest and are simply orphaned.

## Layout

```
<group>/
├── group.lock            # cross-process flock for the commit gate
├── txns.log              # group commit markers
├── move-intent.json      # an in-progress move (reclaimed on recovery)
├── snapshots.json        # registered read snapshots
├── snaplocks/            # per-snapshot liveness flocks
├── work/
│   ├── wal.log
│   ├── manifest.json
│   └── *.sst
└── archive/
    ├── wal.log
    ├── manifest.json
    └── *.sst
```
