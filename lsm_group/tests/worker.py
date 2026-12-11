"""Subprocess entry points used by the concurrency and crash tests.

Run with ``python -I worker.py <group_dir> <mode> [args...]`` so the child is
fully isolated from the parent's environment (modulo the explicit fail-point
variables the tests set on purpose).
"""

import os
import sys
import time

sys.path.insert(
    0,
    os.path.dirname(os.path.dirname(os.path.dirname(
        os.path.abspath(__file__)))),
)

from lsm_group import (  # noqa: E402
    ARCHIVE,
    WORK,
    CodeConflict,
    DatabaseGroup,
    IndexNotEnabled,
    RetryableConflict,
)
from lsm_group._fail import InjectedFault  # noqa: E402


def _open(group_dir):
    return DatabaseGroup(group_dir)


def writer(group_dir, db_name, prefix, count, delay_ms):
    """Commit *count* out-of-range keys, retrying optimistic conflicts."""
    group = _open(group_dir)
    committed = 0
    for i in range(count):
        key = ("%s-%05d" % (prefix, i)).encode()
        for attempt in range(100):
            try:
                group.put(db_name, key, b"v")
                committed += 1
                break
            except RetryableConflict:
                time.sleep(0.005)
        if delay_ms:
            time.sleep(delay_ms / 1000.0)
    group.close()
    print(committed)


def dual_writers(group_dir, count, delay_ms):
    """Two independent writer streams, one per member database.

    Both run as threads inside one subprocess (each opens its own group
    handle), which is enough to exercise independent out-of-range commit
    streams against a move driven by yet another process.
    """
    import threading

    results = {}

    def stream(db_name, prefix):
        group = _open(group_dir)
        committed = 0
        for i in range(count):
            key = ("%s-%05d" % (prefix, i)).encode()
            for _ in range(100):
                try:
                    group.put(db_name, key, b"v")
                    committed += 1
                    break
                except RetryableConflict:
                    time.sleep(0.005)
            if delay_ms:
                time.sleep(delay_ms / 1000.0)
        group.close()
        results[db_name] = committed

    threads = [
        threading.Thread(target=stream, args=(WORK, "zwork")),
        threading.Thread(target=stream, args=(ARCHIVE, "zarch")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    print("work:%d archive:%d" % (results[WORK], results[ARCHIVE]))


def maintain(group_dir):
    """Run one flush/compact/flush cycle in an independent process."""
    group = _open(group_dir)
    group.flush()
    group.compact()
    group.flush()
    group.close()
    print("maintained")


def move_once(group_dir, start, end):
    group = _open(group_dir)
    try:
        moved = group.move_range(start.encode(), end.encode())
        print("moved:%d" % moved)
    except InjectedFault:
        # The fail point models a hard process exit at the commit point.
        os._exit(42)
    finally:
        try:
            group.close()
        except Exception:
            pass


def put_once(group_dir, db_name, key):
    group = _open(group_dir)
    try:
        group.put(db_name, key.encode(), b"v", ttl_ms=60000)
        print("put-ok")
    except InjectedFault:
        os._exit(42)
    finally:
        try:
            group.close()
        except Exception:
            pass


def verify(group_dir):
    """Reopen the group and print a stable textual summary of both views."""
    group = _open(group_dir)
    with group.read_transaction() as txn:
        work = sorted(txn.work.range())
        archive = sorted(txn.archive.range())
    group.close()
    for name, rows in (("work", work), ("archive", archive)):
        for key, value in rows:
            print("%s %s=%s" % (name, key.decode(), value.decode()))


def snapshot_holder(group_dir, seconds):
    """Keep one read transaction open, then report what it still sees."""
    group = _open(group_dir)
    with group.read_transaction() as txn:
        before = sorted(txn.work.range())
        time.sleep(seconds)
        after = sorted(txn.work.range())
        assert before == after, "snapshot changed under a read transaction"
        print("stable:%d" % len(after))
    group.close()


def _wait_for(path, timeout=60.0):
    deadline = time.time() + timeout
    while not os.path.exists(path):
        if time.time() > deadline:
            raise SystemExit("timed out waiting for %s" % path)
        time.sleep(0.005)


def _touch(path):
    with open(path, "wb") as fh:
        fh.write(b"x")


def index_writer(group_dir, db_name, key, code, barrier_dir):
    """Open the group early, wait at a barrier, then register one new code.

    Two of these running against different member databases race the same
    code: exactly one must commit, the other must fail with CodeConflict,
    leaving neither its record nor a stray code binding behind.
    """
    group = _open(group_dir)
    ready = os.path.join(barrier_dir, "ready-" + db_name)
    go = os.path.join(barrier_dir, "go")
    _touch(ready)
    _wait_for(go)
    try:
        group.put(db_name, key.encode(), code.encode() + b"-payload")
        print("committed")
    except CodeConflict:
        print("conflict")
    finally:
        group.close()


def code_lookup(group_dir, code):
    """Resolve one code in a fresh process; prints db:key or 'absent'."""
    group = _open(group_dir)
    try:
        with group.read_transaction() as txn:
            hit = txn.find_by_code(code.encode())
    except IndexNotEnabled:
        print("disabled")
        group.close()
        return
    if hit is None:
        print("absent")
    else:
        print("%s:%s" % (hit.db_name, hit.key.decode()))
    group.close()


def enable_index(group_dir, hook=None):
    """Enable the code index in an independent process."""
    group = _open(group_dir)
    if hook:
        os.environ["LSM_INDEX_HOOK"] = hook
    try:
        info = group.enable_code_index()
        print("enabled:%d" % info["indexed"])
    except InjectedFault:
        os._exit(42)
    finally:
        try:
            group.close()
        except Exception:
            pass


def enable_index_crash(group_dir, failpoint_spec):
    """Enable with an armed fail point and hard-exit when it fires, so the
    group is reopened by another process exactly as after a real crash."""
    os.environ["LSM_FAILPOINT"] = failpoint_spec
    group = _open(group_dir)
    try:
        info = group.enable_code_index()
        print("enabled:%d" % info["indexed"])
    except InjectedFault:
        os._exit(42)
    finally:
        try:
            group.close()
        except Exception:
            pass


def online_writer(group_dir, db_name, prefix, count, barrier_dir):
    """Open the group before its index exists, then commit through the whole
    enable window: a correction, new records and a deletion.

    Signals readiness with a barrier file and blocks on a ``go`` file so the
    parent can hold the process at a known point of the enable sequence.
    """
    group = _open(group_dir)
    ready = os.path.join(barrier_dir, "ready-" + prefix)
    go = os.path.join(barrier_dir, "go")
    done = os.path.join(barrier_dir, "done-" + prefix)
    _touch(ready)
    _wait_for(go)
    committed = 0
    try:
        # 1) a confirmed code correction of a seeded permanent record
        group.put(db_name, ("%s-fix" % prefix).encode(),
                  ("CX%s-%012d" % (db_name[0].upper(), 0)).encode()
                  + b"-corrected")
        committed += 1
        # 2) brand new permanent records
        for i in range(count):
            group.put(db_name, ("%s-new-%03d" % (prefix, i)).encode(),
                  ("NX%s-%012d" % (db_name[0].upper(), i)).encode()
                  + b"-payload")
            committed += 1
        # 3) a confirmed deletion that releases a seeded code
        group.delete(db_name, ("%s-del" % prefix).encode())
        committed += 1
        _touch(done)
        print("committed:%d" % committed)
    finally:
        group.close()


def main(argv):
    group_dir = argv[1]
    mode = argv[2]
    if mode == "writer":
        writer(group_dir, argv[3], argv[4], int(argv[5]), float(argv[6]))
    elif mode == "dual-writers":
        dual_writers(group_dir, int(argv[3]), float(argv[4]))
    elif mode == "maintain":
        maintain(group_dir)
    elif mode == "move":
        move_once(group_dir, argv[3], argv[4])
    elif mode == "put":
        put_once(group_dir, argv[3], argv[4])
    elif mode == "verify":
        verify(group_dir)
    elif mode == "snapshot":
        snapshot_holder(group_dir, float(argv[3]))
    elif mode == "index-writer":
        index_writer(group_dir, argv[3], argv[4], argv[5], argv[6])
    elif mode == "code-lookup":
        code_lookup(group_dir, argv[3])
    elif mode == "enable-index":
        enable_index(group_dir, argv[3] if len(argv) > 3 else None)
    elif mode == "enable-index-crash":
        enable_index_crash(group_dir, argv[3])
    elif mode == "online-writer":
        online_writer(group_dir, argv[3], argv[4], int(argv[5]), argv[6])
    else:
        raise SystemExit("unknown mode %r" % mode)


if __name__ == "__main__":
    main(sys.argv)
