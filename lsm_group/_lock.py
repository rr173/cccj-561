"""Inter-process locks and the cross-process snapshot registry.

The group directory carries two coordination files:

``group.lock``
    A byte-range ``flock`` gate.  Every commit (ordinary write or range move)
    and every compaction holds the exclusive lock for its short critical
    section; read transactions only take it momentarily while registering a
    snapshot.

``snapshots.json``
    Lists every open read transaction as ``{seq, pid, token}``.  Each entry is
    backed by a ``snap-<token>.lock`` file holding a flock: while the owning
    process is alive and the transaction open the flock is held, so stale
    entries left by a crashed process can be detected with a non-blocking lock
    attempt and pruned.  The registry therefore needs no crash-time cleanup.
"""

import fcntl
import json
import os
import uuid

from ._io import atomic_write


class FileLock:
    """Exclusive ``flock`` wrapper, reentrant within one process.

    The depth counter matters because higher-level operations (e.g. a
    compaction invoked inside an already-held group critical section) nest
    lock acquisitions: a nested release must not unlock the file out from
    under the outer holder.
    """

    def __init__(self, path):
        self.path = path
        self._fh = open(path, "a+b")
        self._depth = 0

    def acquire(self):
        if self._depth == 0:
            fcntl.flock(self._fh.fileno(), fcntl.LOCK_EX)
        self._depth += 1

    def try_acquire(self):
        """Non-blocking acquire; False means another process holds the lock."""
        if self._depth > 0:
            self._depth += 1
            return True
        try:
            fcntl.flock(
                self._fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        self._depth = 1
        return True

    def release(self):
        if self._depth == 0:
            return
        self._depth -= 1
        if self._depth == 0:
            fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *exc):
        self.release()

    def close(self):
        while self._depth > 0:
            self.release()
        self._fh.close()


class SnapshotRegistry:
    def __init__(self, directory):
        self._dir = directory
        self._path = os.path.join(directory, "snapshots.json")
        self._snap_dir = os.path.join(directory, "snaplocks")
        os.makedirs(self._snap_dir, exist_ok=True)

    # -- raw registry file -------------------------------------------------

    def _read(self):
        try:
            with open(self._path, "rb") as fh:
                return json.loads(fh.read().decode("utf-8"))
        except (OSError, ValueError):
            return []

    def _write(self, entries):
        atomic_write(self._path, json.dumps(entries).encode("utf-8"))

    # -- liveness probe ----------------------------------------------------

    def _is_alive(self, entry):
        lock_path = os.path.join(self._snap_dir, "snap-%s.lock" % entry["token"])
        try:
            fh = open(lock_path, "ab")
        except OSError:
            return False
        try:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True  # owner still holds it
            # We got the lock: the owner is gone (or never existed).
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            return False
        finally:
            fh.close()

    def prune(self):
        """Drop entries whose owning process no longer holds its lock."""
        entries = self._read()
        alive = [e for e in entries if self._is_alive(e)]
        if len(alive) != len(entries):
            self._write(alive)
            for entry in entries:
                if entry not in alive:
                    stale = os.path.join(
                        self._snap_dir, "snap-%s.lock" % entry["token"])
                    try:
                        os.unlink(stale)
                    except OSError:
                        pass
        return alive

    # -- transaction lifecycle --------------------------------------------

    def register(self, seq):
        """Create a durable snapshot entry at *seq* and return its token."""
        token = uuid.uuid4().hex
        lock_path = os.path.join(self._snap_dir, "snap-%s.lock" % token)
        lock_fh = open(lock_path, "ab")
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)  # held until close()
        entries = self.prune()
        entries.append({"seq": seq, "pid": os.getpid(), "token": token})
        self._write(entries)
        return token, lock_fh

    def unregister(self, token, lock_fh):
        try:
            entries = self._read()
            entries = [e for e in entries if e["token"] != token]
            self._write(entries)
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
            lock_fh.close()
            lock_path = os.path.join(self._snap_dir, "snap-%s.lock" % token)
            try:
                os.unlink(lock_path)
            except OSError:
                pass
