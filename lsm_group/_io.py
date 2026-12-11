"""Small durability helpers built on top of plain POSIX files."""

import os
import tempfile
import threading

from ._fail import failpoint


def fsync_dir(path):
    """fsync a directory so a rename/unlink inside it is durable."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def durable_rename(src, dst, dir_path):
    """Atomic rename followed by a directory fsync."""
    os.replace(src, dst)
    fsync_dir(dir_path)


def atomic_write(path, data):
    """Write *data* to *path* via a temp file, fsync and atomic rename."""
    directory = os.path.dirname(path) or "."
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        durable_rename(tmp, path, directory)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


# One registry per absolute path, shared by every AppendLog handle in this
# process.  It owns the single writer file descriptor and the lock that
# serializes access to it, so two DatabaseGroup objects opened against the
# same directory can never hold competing cursors onto the same WAL.
_HANDLES = {}
_HANDLES_GUARD = threading.Lock()


class _SharedHandle:
    def __init__(self, path):
        self.path = path
        # Unbuffered O_APPEND: the kernel positions each whole write at the
        # current end of file atomically, even across processes.
        self.fh = open(path, "ab", buffering=0)
        self.lock = threading.Lock()
        self.inode = self._current_inode()
        self.refs = 0

    def _current_inode(self):
        try:
            return os.stat(self.path).st_ino
        except FileNotFoundError:
            return None

    def reopen_if_stale(self):
        """Reopen when another process (or a rewrite) replaced the inode."""
        current = self._current_inode()
        if current is not None and current != self.inode:
            try:
                self.fh.close()
            except OSError:
                pass
            self.fh = open(self.path, "ab", buffering=0)
            self.inode = current


def _shared_handle(path):
    path = os.path.abspath(path)
    with _HANDLES_GUARD:
        handle = _HANDLES.get(path)
        if handle is None:
            handle = _SharedHandle(path)
            _HANDLES[path] = handle
        handle.refs += 1
        return handle


class AppendLog:
    """Append-only log whose records survive partial writes and crashes.

    Records are framed by :mod:`lsm_group._frame`; a torn tail is simply
    ignored by readers.  Every successful :meth:`append` is followed by
    ``fsync`` unless the caller batches several records and calls
    :meth:`flush` itself.

    All handles for one path inside a process share a single unbuffered
    ``O_APPEND`` descriptor (see :class:`_SharedHandle`).  This matters when
    several ``DatabaseGroup`` objects are open concurrently: replacing the
    log file via :meth:`rewrite` cannot strand another handle's writes on an
    unlinked "ghost" inode, and the shared lock keeps the framing bytes from
    distinct threads contiguous.
    """

    def __init__(self, path, failpoint_name):
        self.path = os.path.abspath(path)
        self._name = failpoint_name
        self._shared = _shared_handle(self.path)

    def write_raw(self, blob, sync=True):
        """Append one blob, honouring the discard/raise fail point."""
        shared = self._shared
        with shared.lock:
            shared.reopen_if_stale()
            if failpoint(self._name):
                return  # injected torn write: bytes never reach the file
            shared.fh.write(blob)
            if failpoint(self._name + ".pre_fsync"):
                return  # bytes may be sitting only in the page cache
            shared.fh.flush()
            os.fsync(shared.fh.fileno())

    def append(self, frame, sync=True):
        self.write_raw(frame, sync)

    def flush(self):
        shared = self._shared
        with shared.lock:
            shared.reopen_if_stale()
            if failpoint(self._name + ".pre_fsync"):
                return
            shared.fh.flush()
            os.fsync(shared.fh.fileno())

    def close(self):
        """Drop this logical log's reference.

        The descriptor is process-shared, so the underlying fd is closed
        only when the last handle for the path goes away.
        """
        with _HANDLES_GUARD:
            handle = _HANDLES.get(self.path)
            if handle is None:
                return
            handle.refs -= 1
            if handle.refs <= 0:
                try:
                    handle.fh.close()
                except OSError:
                    pass
                _HANDLES.pop(self.path, None)

    def read(self):
        """Return the full log contents (torn tail included; readers parse)."""
        with open(self.path, "rb") as fh:
            return fh.read()

    def rewrite(self, blob):
        """Durably replace the whole log (used when prefix records checkpoint
        into sorted segment files, or to prune aborted/torn frames).

        If the surviving bytes are identical to what is already on disk, no
        rename happens, which keeps every other shared descriptor pointing at
        the same inode for the common no-op recovery path.
        """
        directory = os.path.dirname(self.path) or "."
        shared = self._shared
        with shared.lock:
            current = self.read()
            if current == blob:
                return
            fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=directory)
            try:
                with os.fdopen(fd, "wb") as fh:
                    fh.write(blob)
                    fh.flush()
                    os.fsync(fh.fileno())
                durable_rename(tmp, self.path, directory)
            except BaseException:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
            try:
                shared.fh.close()
            except OSError:
                pass
            shared.fh = open(self.path, "ab", buffering=0)
            shared.inode = os.stat(self.path).st_ino


def _reset_for_tests():
    """Close every process-shared WAL descriptor (test teardown only)."""
    with _HANDLES_GUARD:
        for handle in _HANDLES.values():
            try:
                handle.fh.close()
            except OSError:
                pass
        _HANDLES.clear()