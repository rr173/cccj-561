"""Per-database LSM storage: versioned memtable, WAL and sorted segments.

A *version* is ``(sequence, expires_at, value)`` where ``value is None`` marks
a deletion tombstone and ``expires_at`` is an absolute millisecond deadline
(0 == never expires).  Every version ever written is kept in an in-memory
per-key version chain; sorted segment (SST) files and the write-ahead log are
durable mirrors of those chains.

Cross-process refreshes rely on a manifest generation counter: whenever
another process flushes or compacts, the manifest generation changes and this
process rebuilds the affected database's chains from the segment list plus the
still-relevant WAL frames.
"""

import json
import os

from ._fail import failpoint
from ._frame import (
    KIND_DELETE,
    KIND_PUT,
    decode_op_payload,
    encode_frame,
    encode_op,
    iter_frames,
)
from ._io import AppendLog, atomic_write, durable_rename, fsync_dir


class Version:
    __slots__ = ("seq", "expires_at", "value")

    def __init__(self, seq, expires_at, value):
        self.seq = seq
        self.expires_at = expires_at or 0
        self.value = value  # bytes for a put, None for a tombstone

    @property
    def is_tombstone(self):
        return self.value is None

    def __repr__(self):  # pragma: no cover - debugging aid
        return "Version(seq=%d, exp=%d, %r)" % (
            self.seq, self.expires_at, self.value)


def _insert_sorted(chain, version):
    """Insert *version* keeping the chain ordered by ascending sequence."""
    if chain and chain[-1].seq < version.seq:
        chain.append(version)
        return
    chain.append(version)
    chain.sort(key=lambda v: v.seq)


class Database:
    def __init__(self, directory, db_id):
        self.directory = directory
        self.id = db_id
        os.makedirs(directory, exist_ok=True)
        self._manifest_path = os.path.join(directory, "manifest.json")
        self._wal_path = os.path.join(directory, "wal.log")
        # key (bytes) -> list[Version], ordered by ascending sequence
        self.chains = {}
        self.generation = -1
        self.segments = []
        self.next_id = 1
        self.watermark = 0  # highest sequence fully held in SST files
        self.wal = AppendLog(self._wal_path, "wal.%d" % db_id)

    # ------------------------------------------------------------------
    # manifest
    # ------------------------------------------------------------------

    def _read_manifest(self):
        try:
            with open(self._manifest_path, "rb") as fh:
                return json.loads(fh.read().decode("utf-8"))
        except (OSError, ValueError):
            return None

    def _write_manifest(self, manifest):
        atomic_write(self._manifest_path,
                     json.dumps(manifest).encode("utf-8"))

    def _sst_path(self, segment_id):
        return os.path.join(self.directory, "%08d.sst" % segment_id)

    # ------------------------------------------------------------------
    # (re)loading from disk
    # ------------------------------------------------------------------

    def _load_segment(self, path):
        with open(path, "rb") as fh:
            data = fh.read()
        versions = []
        for kind, payload in iter_frames(data):
            if kind not in (KIND_PUT, KIND_DELETE):
                continue
            db_id, seq, expires_at, key, value = decode_op_payload(payload)
            if db_id != self.id:
                continue
            versions.append((key, Version(
                seq, expires_at, None if kind == KIND_DELETE else value)))
        return versions

    def _rebuild(self, committed_seqs):
        """Rebuild every version chain from SSTs plus committed WAL frames."""
        manifest = self._read_manifest()
        chains = {}
        if manifest is not None:
            self.generation = manifest["generation"]
            self.segments = list(manifest["segments"])
            self.next_id = manifest["next_id"]
            self.watermark = manifest.get("watermark", 0)
            for segment_id in self.segments:
                for key, version in self._load_segment(
                        self._sst_path(segment_id)):
                    _insert_sorted(chains.setdefault(key, []), version)
        else:
            self.generation = -1
            self.segments = []
            self.next_id = 1
            self.watermark = 0

        for kind, payload in iter_frames(self.wal.read()):
            if kind not in (KIND_PUT, KIND_DELETE):
                continue
            db_id, seq, expires_at, key, value = decode_op_payload(payload)
            if db_id != self.id or seq not in committed_seqs:
                continue
            _insert_sorted(chains.setdefault(key, []), Version(
                seq, expires_at, None if kind == KIND_DELETE else value))
        self.chains = chains

    def refresh(self, committed_seqs):
        """Pick up commits and segment swaps produced by another process."""
        manifest = self._read_manifest()
        gen = manifest["generation"] if manifest else -1
        if gen != self.generation:
            self._rebuild(committed_seqs)
            return
        # Same generation: only new WAL frames can have appeared.
        seen = {(key, version.seq)
                for key, chain in self.chains.items()
                for version in chain}
        for kind, payload in iter_frames(self.wal.read()):
            if kind not in (KIND_PUT, KIND_DELETE):
                continue
            db_id, seq, expires_at, key, value = decode_op_payload(payload)
            if db_id != self.id or seq not in committed_seqs:
                continue
            if (key, seq) in seen:
                continue
            _insert_sorted(self.chains.setdefault(key, []), Version(
                seq, expires_at, None if kind == KIND_DELETE else value))
            seen.add((key, seq))

    # ------------------------------------------------------------------
    # in-process mutation
    # ------------------------------------------------------------------

    def apply(self, seq, expires_at, key, value):
        """Apply one committed op to the in-memory chain (value None=delete)."""
        _insert_sorted(self.chains.setdefault(key, []),
                       Version(seq, expires_at, value))

    def latest(self, key):
        chain = self.chains.get(key)
        return chain[-1] if chain else None

    def chain(self, key):
        return self.chains.get(key, ())

    def keys_sorted(self):
        return sorted(self.chains.keys())

    # ------------------------------------------------------------------
    # WAL
    # ------------------------------------------------------------------

    def wal_append(self, seq, expires_at, key, value, sync=True):
        """Append one op; pass ``value=None`` for a deletion tombstone."""
        frame = encode_op(self.id, seq, expires_at or 0, key, value)
        self.wal.append(frame, sync)

    def wal_append_batch(self, ops):
        """Append several ``(seq, expires_at, key, value)`` ops with one
        fsync for the whole batch, so a multi-record transaction pays the
        durability cost once instead of once per record."""
        blob = bytearray()
        for seq, expires_at, key, value in ops:
            blob += encode_op(self.id, seq, expires_at or 0, key, value)
        if blob:
            self.wal.write_raw(bytes(blob))

    def wal_rewrite_committed(self, committed_seqs):
        """Drop torn frames and every record belonging to an aborted txn."""
        kept = bytearray()
        for kind, payload in iter_frames(self.wal.read()):
            if kind not in (KIND_PUT, KIND_DELETE):
                continue
            db_id, seq, expires_at, key, value = decode_op_payload(payload)
            if db_id == self.id and seq in committed_seqs:
                kept += encode_frame(kind, payload)
        self.wal.rewrite(bytes(kept))

    def wal_truncate(self, watermark):
        """Keep only WAL frames whose sequence is above *watermark*."""
        kept = bytearray()
        for kind, payload in iter_frames(self.wal.read()):
            if kind not in (KIND_PUT, KIND_DELETE):
                continue
            db_id, seq, expires_at, key, value = decode_op_payload(payload)
            if db_id == self.id and seq > watermark:
                kept += encode_frame(kind, payload)
        self.wal.rewrite(bytes(kept))

    # ------------------------------------------------------------------
    # flush: volatile versions above the watermark -> one new SST
    # ------------------------------------------------------------------

    def flush(self):
        """Write every version above the current watermark into a new SST.

        The group already holds the commit mutex and flock when this runs;
        this method does no locking of its own.
        """
        max_seq = self.watermark
        blob = bytearray()
        for key in self.keys_sorted():
            for version in self.chains[key]:
                if version.seq <= self.watermark:
                    continue  # already captured by an older segment
                blob += encode_op(
                    self.id, version.seq, version.expires_at, key,
                    None if version.is_tombstone else version.value)
                max_seq = max(max_seq, version.seq)
        if max_seq == self.watermark:
            return 0
        segment_id = self.next_id
        self._write_sst(self._sst_path(segment_id), bytes(blob))
        manifest = {
            "generation": self.generation + 1 if self.generation >= 0 else 1,
            "segments": self.segments + [segment_id],
            "next_id": segment_id + 1,
            "watermark": max_seq,
        }
        self._write_manifest(manifest)
        self.wal_truncate(max_seq)
        self._adopt_manifest(manifest)
        return segment_id

    def _write_sst(self, path, blob):
        directory = os.path.dirname(path)
        tmp = path + ".tmp"
        if failpoint("sst.%d.write" % self.id):
            # Simulate a partially written data page: keep a truncated temp
            # file but never atomically rename it into place, so the manifest
            # can never reference a segment whose frames are torn.
            with open(tmp, "wb") as fh:
                fh.write(blob[: max(1, len(blob) // 2)])
                fh.flush()
                os.fsync(fh.fileno())
            from ._fail import InjectedFault
            raise InjectedFault(
                "simulated crash while writing SST %s" % path)
        with open(tmp, "wb") as fh:
            fh.write(blob)
            fh.flush()
            os.fsync(fh.fileno())
        durable_rename(tmp, path, directory)

    def _adopt_manifest(self, manifest):
        self.generation = manifest["generation"]
        self.segments = list(manifest["segments"])
        self.next_id = manifest["next_id"]
        self.watermark = manifest["watermark"]

    # ------------------------------------------------------------------
    # compaction: merge every segment, drop versions no snapshot can need
    # ------------------------------------------------------------------

    def compact(self, oldest_seq, committed_seqs):
        """Compact while the group's commit mutex and flock are held.

        *oldest_seq* is the sequence of the oldest live read transaction, or
        ``None`` when no reader is registered.  A snapshot at sequence S needs
        the chain tip at or below S plus every version newer than S, so those
        are exactly the versions retained; without any reader only each key's
        newest state has to remain reconstructable.
        """
        # Another process may have swapped segments first; converge.
        manifest = self._read_manifest()
        gen = manifest["generation"] if manifest else -1
        if gen != self.generation:
            self._rebuild(committed_seqs)

        merged = {}
        for key, chain in self.chains.items():
            if oldest_seq is None:
                merged[key] = [chain[-1]]
                continue
            kept = [v for v in chain if v.seq > oldest_seq]
            for version in reversed(chain):
                if version.seq <= oldest_seq:
                    kept.insert(0, version)  # tip visible at the snapshot
                    break
            if not kept:
                kept = [chain[-1]]
            merged[key] = kept

        blob = bytearray()
        max_seq = self.watermark
        for key in sorted(merged.keys()):
            for version in merged[key]:
                blob += encode_op(
                    self.id, version.seq, version.expires_at, key,
                    None if version.is_tombstone else version.value)
                max_seq = max(max_seq, version.seq)

        segment_id = self.next_id
        self._write_sst(self._sst_path(segment_id), bytes(blob))
        old_segments = list(self.segments)
        new_manifest = {
            "generation": self.generation + 1,
            "segments": [segment_id],
            "next_id": segment_id + 1,
            "watermark": max(max_seq, self.watermark),
        }
        self._write_manifest(new_manifest)
        self.wal_truncate(new_manifest["watermark"])
        for old_id in old_segments:
            try:
                os.unlink(self._sst_path(old_id))
            except OSError:
                pass
        fsync_dir(self.directory)
        self.chains = merged
        self._adopt_manifest(new_manifest)
        return segment_id

    def close(self):
        self.wal.close()
