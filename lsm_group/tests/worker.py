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
    DatabaseGroup,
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
    else:
        raise SystemExit("unknown mode %r" % mode)


if __name__ == "__main__":
    main(sys.argv)
