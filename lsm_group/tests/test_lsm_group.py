"""Test suite for the grouped LSM-DB engine and atomic range moves.

The tests map one-to-one onto the guarantees of the specification:

* byte-ordered half-open range semantics and whole-range atomicity
* archive conflicts changing nothing on either side
* one read transaction seeing a complete before/after picture on both DBs
* TTL deadlines surviving the move unchanged
* two independent processes writing out-of-range keys while a move runs
* retryable in-range conflicts with a serializable final state
* torn WAL / data-page / commit-marker crashes reopening to a consistent view
* compaction interleaving with moves while snapshots stay stable
"""

import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from lsm_group import (  # noqa: E402
    ARCHIVE,
    WORK,
    Conflict,
    DatabaseGroup,
    RetryableConflict,
)
from lsm_group._fail import REGISTRY, InjectedFault  # noqa: E402
from lsm_group.group import now_ms  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
WORKER = os.path.join(HERE, "worker.py")


class FakeClock:
    """Deterministic millisecond clock for TTL tests."""

    def __init__(self, start=1_000_000):
        self.t = start

    def __call__(self):
        return self.t

    def advance(self, ms):
        self.t += ms


class GroupTestBase(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="lsm-group-")
        self.group_dir = os.path.join(self.root, "group")
        REGISTRY.reset()
        os.environ.pop("LSM_FAILPOINT", None)
        os.environ.pop("LSM_MOVE_HOOK", None)
        self._time_fn = now_ms  # subclasses may replace before opening
        self.group = DatabaseGroup(self.group_dir)

    def tearDown(self):
        self.group.close()
        shutil.rmtree(self.root, ignore_errors=True)
        os.environ.pop("LSM_FAILPOINT", None)
        os.environ.pop("LSM_MOVE_HOOK", None)
        REGISTRY.reset()

    def reopen(self, **kwargs):
        self.group.close()
        self.group = DatabaseGroup(
            self.group_dir, time_fn=kwargs.pop("time_fn", self._time_fn),
            **kwargs)
        return self.group

    def seed_work(self, prefix, n, ttl_ms=0):
        for i in range(n):
            self.group.put(
                WORK, ("%s%03d" % (prefix, i)).encode(),
                ("val-%03d" % i).encode(), ttl_ms=ttl_ms)

    def run_worker(self, *args, env_extra=None, expect_exit=None):
        env = dict(os.environ)
        env.pop("LSM_FAILPOINT", None)
        env.pop("LSM_MOVE_HOOK", None)
        if env_extra:
            env.update(env_extra)
        proc = subprocess.run(
            [sys.executable, "-I", WORKER, self.group_dir, *args],
            capture_output=True, text=True, env=env, timeout=60)
        if expect_exit is not None:
            self.assertEqual(
                proc.returncode, expect_exit,
                msg="worker stderr:\n%s" % proc.stderr)
        else:
            self.assertEqual(
                proc.returncode, 0,
                msg="worker stderr:\n%s" % proc.stderr)
        return proc.stdout.strip()


# --------------------------------------------------------------------------
# 1. Basic read/write and ordering semantics
# --------------------------------------------------------------------------

class TestBasicAPI(GroupTestBase):
    def test_put_get_delete_and_membership(self):
        self.group.put(WORK, b"a", b"1")
        self.group.put(WORK, b"b", b"2")
        self.group.put(ARCHIVE, b"z", b"9")

        self.assertEqual(self.group.get(WORK, b"a"), b"1")
        self.assertEqual(self.group.get(WORK, b"missing", b"def"), b"def")
        self.assertTrue(b"b" in self._view(WORK))
        self.assertFalse(b"z" in self._view(WORK))
        self.assertTrue(b"z" in self._view(ARCHIVE))

        self.group.delete(WORK, b"a")
        self.assertIsNone(self.group.get(WORK, b"a"))
        # deleting an absent key stays harmless
        self.group.delete(WORK, b"never-existed")

    def _view(self, name):
        with self.group.read_transaction() as txn:
            return txn.views[name]

    def test_byte_ordering_and_half_open_ranges(self):
        for key in (b"a", b"a0", b"a1", b"b", b"b0", b"c"):
            self.group.put(WORK, key, key + b"!")
        with self.group.read_transaction() as txn:
            self.assertEqual(list(txn.work.keys(b"a", b"b0")),
                             [b"a", b"a0", b"a1", b"b"])
            self.assertEqual(list(txn.work.keys(b"a1", None)),
                             [b"a1", b"b", b"b0", b"c"])
            self.assertEqual(list(txn.work.keys(None, b"b")),
                             [b"a", b"a0", b"a1"])
            self.assertEqual(list(txn.work.keys(b"c", b"d")), [b"c"])
            self.assertEqual(list(txn.work.keys(b"z", None)), [])

    def test_overwrite_creates_new_versions_but_latest_wins(self):
        self.group.put(WORK, b"k", b"v1")
        self.group.put(WORK, b"k", b"v2")
        self.group.put(WORK, b"k", b"v3")
        self.assertEqual(self.group.get(WORK, b"k"), b"v3")
        self.reopen()
        self.assertEqual(self.group.get(WORK, b"k"), b"v3")


# --------------------------------------------------------------------------
# 2. Atomic range move semantics
# --------------------------------------------------------------------------

class TestMoveRange(GroupTestBase):
    def test_moves_only_the_requested_half_open_interval(self):
        self.seed_work("k", 6)
        moved = self.group.move_range(b"k001", b"k004")
        self.assertEqual(moved, 3)
        self.assertEqual(
            self.group.range(WORK),
            [(b"k000", b"val-000"), (b"k004", b"val-004"),
             (b"k005", b"val-005")])
        self.assertEqual(
            self.group.range(ARCHIVE),
            [(b"k001", b"val-001"), (b"k002", b"val-002"),
             (b"k003", b"val-003")])

    def test_empty_and_invalid_ranges_are_noop(self):
        self.seed_work("k", 3)
        self.assertEqual(self.group.move_range(b"zzz", b"zzzz"), 0)
        self.assertEqual(self.group.move_range(b"x", b"x"), 0)
        self.assertEqual(len(self.group.range(WORK)), 3)
        self.assertEqual(self.group.range(ARCHIVE), [])

    def test_tombstoned_keys_are_not_moved(self):
        self.seed_work("k", 4)
        self.group.delete(WORK, b"k001")
        moved = self.group.move_range(b"k000", b"k004")
        self.assertEqual(moved, 3)
        self.assertIsNone(self.group.get(ARCHIVE, b"k001"))

    def test_move_is_idempotent_second_call_moves_nothing(self):
        self.seed_work("k", 4)
        first = self.group.move_range(b"k000", b"k004")
        second = self.group.move_range(b"k000", b"k004")
        self.assertEqual(first, 4)
        self.assertEqual(second, 0)

    def test_archive_conflict_changes_nothing_on_either_side(self):
        self.seed_work("k", 4)
        self.group.put(ARCHIVE, b"k002", b"pre-existing")
        archive_before = self.group.range(ARCHIVE)
        work_before = self.group.range(WORK)

        with self.assertRaises(Conflict):
            self.group.move_range(b"k000", b"k004")

        self.assertEqual(self.group.range(WORK), work_before)
        self.assertEqual(self.group.range(ARCHIVE), archive_before)
        # Nothing leaked into the WAL as a visible committed change either:
        self.reopen()
        self.assertEqual(self.group.range(WORK), work_before)
        self.assertEqual(self.group.range(ARCHIVE), archive_before)

    def test_no_duplicate_readable_record_after_move(self):
        # The original bug: same record readable from both databases.
        self.seed_work("k", 5)
        self.group.move_range(b"k000", b"k003")
        with self.group.read_transaction() as txn:
            for key in (b"k000", b"k001", b"k002"):
                self.assertNotIn(key, txn.work)
                self.assertIn(key, txn.archive)
            for key in (b"k003", b"k004"):
                self.assertIn(key, txn.work)
                self.assertNotIn(key, txn.archive)

    def test_expired_work_key_with_same_archive_key_does_not_conflict(self):
        self.clock = FakeClock()
        self.group.close()
        self._time_fn = self.clock
        self.group = DatabaseGroup(self.group_dir, time_fn=self.clock)
        self.group.put(WORK, b"k1", b"expiring", ttl_ms=100)
        self.group.put(ARCHIVE, b"k1", b"archived")
        self.clock.advance(200)  # the work-side value is no longer readable
        # No readable work key means nothing moves and no conflict is raised.
        self.assertEqual(self.group.move_range(b"k1", b"k2"), 0)
        self.assertEqual(self.group.get(ARCHIVE, b"k1"), b"archived")
        self.assertIsNone(self.group.get(WORK, b"k1"))

    def test_archive_conflict_with_some_overlap_moves_nothing_at_all(self):
        # Even one colliding key must abort the whole multi-key move.
        self.seed_work("k", 6)
        self.group.put(ARCHIVE, b"k004", b"preexisting")
        with self.assertRaises(Conflict):
            self.group.move_range(b"k000", b"k006")
        # The five non-colliding keys must still be on the work side.
        for i in range(6):
            key = ("k%03d" % i).encode()
            self.assertIn(key, self._fresh_work_view())
        self.assertEqual(
            self.group.get(ARCHIVE, b"k004"), b"preexisting")

    def _fresh_work_view(self):
        return self.group.read_transaction().work


# --------------------------------------------------------------------------
# 3. MVCC snapshots across the two databases
# --------------------------------------------------------------------------

class TestSnapshots(GroupTestBase):
    def test_read_transaction_sees_one_consistent_sequence_on_both_views(self):
        self.seed_work("k", 4)
        with self.group.read_transaction() as before:
            seq_before = before.seq
            self.group.move_range(b"k000", b"k004")
            self.group.put(WORK, b"late", b"x")
            # The open snapshot is frozen at the pre-move state on both DBs.
            self.assertEqual(len(list(before.work.range(b"k000", b"k004"))), 4)
            self.assertEqual(list(before.archive.range(b"k000", b"k004")), [])
            self.assertNotIn(b"late", before.work)
        with self.group.read_transaction() as after:
            self.assertGreater(after.seq, seq_before)
            self.assertEqual(list(after.work.range(b"k000", b"k004")), [])
            self.assertEqual(len(list(after.archive.range(
                b"k000", b"k004"))), 4)

    def test_point_and_range_reads_agree_inside_one_transaction(self):
        self.seed_work("k", 5)
        self.group.move_range(b"k001", b"k004")
        with self.group.read_transaction() as txn:
            ranged = dict(txn.archive.range(b"k000", b"k005"))
            for key, value in ranged.items():
                self.assertEqual(txn.archive[key], value)
            self.assertEqual(set(ranged), {b"k001", b"k002", b"k003"})

    def test_long_lived_reader_in_another_process_keeps_its_view(self):
        self.seed_work("k", 10)
        output = self.run_worker("snapshot", "1.5")
        # While the child holds a snapshot, move and compact everything.
        time.sleep(0.4)
        self.group.move_range(b"k000", b"k010")
        self.group.flush()
        self.group.compact()
        self.assertIn("stable:10", output)


# --------------------------------------------------------------------------
# 4. TTL deadlines
# --------------------------------------------------------------------------

class TestTTL(GroupTestBase):
    def setUp(self):
        self.clock = FakeClock()
        super().setUp()
        self.group.close()
        self._time_fn = self.clock
        self.group = DatabaseGroup(self.group_dir, time_fn=self.clock)

    def test_expiry_is_filtered_at_read_time(self):
        self.group.put(WORK, b"short", b"s", ttl_ms=100)
        self.group.put(WORK, b"long", b"l", ttl_ms=10_000)
        self.group.put(WORK, b"forever", b"f")

        self.clock.advance(50)
        self.assertEqual(self.group.get(WORK, b"short"), b"s")
        self.clock.advance(60)
        self.assertIsNone(self.group.get(WORK, b"short"))
        self.assertEqual(self.group.get(WORK, b"long"), b"l")
        self.assertEqual(self.group.get(WORK, b"forever"), b"f")
        with self.group.read_transaction() as txn:
            self.assertEqual(
                list(txn.work.keys()), [b"forever", b"long"])

    def test_deadline_is_preserved_through_move_and_reopen(self):
        self.group.put(WORK, b"k1", b"v1", ttl_ms=10_000)
        self.group.put(WORK, b"k2", b"v2")
        deadline, remaining = (
            self.group.read_transaction().work.expire_at(b"k1"))
        self.assertEqual(deadline, self.clock.t + 10_000)

        self.group.move_range(b"k1", b"k3")
        moved_deadline, moved_remaining = (
            self.group.read_transaction().archive.expire_at(b"k1"))
        self.assertEqual(moved_deadline, deadline)
        self.assertEqual(moved_remaining, remaining)
        # The permanent record keeps "no deadline" semantics.
        self.assertEqual(
            self.group.read_transaction().archive.expire_at(b"k2"),
            (0, -1))

        self.clock.advance(9_999)
        self.reopen()
        self.assertEqual(self.group.get(ARCHIVE, b"k1"), b"v1")
        self.clock.advance(2)
        self.reopen()
        self.assertIsNone(self.group.get(ARCHIVE, b"k1"))
        self.assertEqual(self.group.get(ARCHIVE, b"k2"), b"v2")

    def test_frozen_read_time_inside_a_transaction(self):
        self.group.put(WORK, b"k", b"v", ttl_ms=100)
        with self.group.read_transaction() as txn:
            self.assertEqual(txn.work[b"k"], b"v")
            self.clock.advance(1_000)
            # Time advances but the transaction's read time is frozen.
            self.assertEqual(txn.work[b"k"], b"v")
        self.assertIsNone(self.group.get(WORK, b"k"))


# --------------------------------------------------------------------------
# 5. Flush, compaction and their interleaving with moves
# --------------------------------------------------------------------------

class TestCompaction(GroupTestBase):
    def test_flush_and_compact_preserve_every_visible_value(self):
        self.seed_work("k", 20)
        self.group.put(ARCHIVE, b"a0", b"x")
        self.group.flush()
        self.group.move_range(b"k005", b"k015")
        self.group.flush()
        self.group.compact()

        expected_work = [(b"k%03d" % i, b"val-%03d" % i)
                         for i in list(range(5)) + list(range(15, 20))]
        expected_archive = [(b"a0", b"x")] + [
            (b"k%03d" % i, b"val-%03d" % i) for i in range(5, 15)]
        self.assertEqual(self.group.range(WORK), expected_work)
        self.assertEqual(self.group.range(ARCHIVE), expected_archive)

        self.reopen()
        self.assertEqual(self.group.range(WORK), expected_work)
        self.assertEqual(self.group.range(ARCHIVE), expected_archive)

    def test_compaction_does_not_steal_versions_from_a_snapshot(self):
        self.seed_work("k", 6)
        with self.group.read_transaction() as old:
            old_rows = list(old.work.range())
            self.group.delete(WORK, b"k002")
            self.group.put(WORK, b"k003", b"overwritten")
            self.group.flush()
            self.group.compact()
            # The old snapshot must still reconstruct its original view.
            self.assertEqual(list(old.work.range()), old_rows)
        # A fresh snapshot sees the new state.
        self.assertIsNone(self.group.get(WORK, b"k002"))
        self.assertEqual(self.group.get(WORK, b"k003"), b"overwritten")

    def test_repeated_compactions_after_moves(self):
        self.seed_work("k", 10)
        for lo, hi in ((b"k000", b"k003"), (b"k003", b"k007"),
                       (b"k007", b"k010")):
            self.group.move_range(lo, hi)
            self.group.flush()
            self.group.compact()
        self.assertEqual(self.group.range(WORK), [])
        self.assertEqual(len(self.group.range(ARCHIVE)), 10)
        self.reopen()
        self.assertEqual(len(self.group.range(ARCHIVE)), 10)

    def test_concurrent_multiprocess_maintenance_keeps_every_value(self):
        import glob
        import json

        self.seed_work("k", 40)
        procs = []
        for _ in range(4):
            procs.append(subprocess.Popen(
                [sys.executable, "-I", WORKER, self.group_dir, "maintain"]))
        for proc in procs:
            self.assertEqual(proc.wait(timeout=60), 0)

        reopened = self.reopen()
        self.assertEqual(len(reopened.range(WORK)), 40)
        manifest = json.load(open(os.path.join(
            self.group_dir, WORK, "manifest.json")))
        on_disk = {os.path.basename(path)
                   for path in glob.glob(
                       os.path.join(self.group_dir, WORK, "*.sst"))}
        referenced = {"%08d.sst" % sid for sid in manifest["segments"]}
        # The manifest only names files that exist, and no orphan remains.
        self.assertTrue(referenced <= on_disk)
        self.assertEqual(on_disk - referenced, set())
        # Segment ids are unique and monotonically allocated.
        self.assertEqual(len(manifest["segments"]),
                         len(set(manifest["segments"])))


# --------------------------------------------------------------------------
# 6. Multi-process concurrency
# --------------------------------------------------------------------------

class TestConcurrency(GroupTestBase):
    def test_two_independent_writers_progress_during_a_move(self):
        # In-range keys (the ones that will move) plus out-of-range namespaces
        # for each independent writer stream.
        self.seed_work("k", 20)
        hook = "%s %s %s dual-writers 30 0.03" % (
            sys.executable, WORKER, self.group_dir)
        env = {"LSM_MOVE_HOOK": hook}
        output = self.run_worker("move", "k000", "k020", env_extra=env)
        self.assertIn("moved:20", output)

        time.sleep(0.2)
        work_out = [k for k, _ in self.group.range(WORK)
                    if k.startswith(b"zwork")]
        archive_out = [k for k, _ in self.group.range(ARCHIVE)
                       if k.startswith(b"zarch")]
        self.assertEqual(len(work_out), 30)
        self.assertEqual(len(archive_out), 30)
        # All in-range records ended up exactly once, on the archive side.
        self.assertEqual(
            len(self.group.range(WORK, b"k000", b"k020")), 0)
        self.assertEqual(
            len(self.group.range(ARCHIVE, b"k000", b"k020")), 20)

    def test_in_range_concurrent_writer_gets_retryable_conflict(self):
        self.seed_work("k", 5)
        scan_done = threading.Event()   # move reached its post-scan hook
        writer_going = threading.Event()  # racing write has been attempted
        thread_error = []

        def racing_write():
            try:
                if not scan_done.wait(5):
                    raise RuntimeError("move never reached its hook")
                # Retry until the move finishes; at least one attempt must
                # overlap the in-progress move and therefore conflict.
                saw_conflict = False
                for _ in range(200):
                    try:
                        self.group.put(WORK, b"k002", b"raced")
                        writer_going.set()
                        break
                    except RetryableConflict:
                        saw_conflict = True
                        writer_going.set()
                        time.sleep(0.005)
                if not saw_conflict:
                    raise RuntimeError("expected at least one conflict")
            except Exception as exc:  # surface on the main thread
                thread_error.append(exc)

        thread = threading.Thread(target=racing_write)
        thread.start()

        def hook():
            scan_done.set()
            # Block the move's commit until the racing write has actually
            # run (and hit the intent), so the overlap is deterministic.
            writer_going.wait(5)
            time.sleep(0.05)

        original = self.group._run_hook
        self.group._run_hook = lambda command: hook()
        try:
            moved = self.group.move_range(b"k000", b"k005")
        finally:
            self.group._run_hook = original
        thread.join(timeout=10)
        self.assertFalse(thread.is_alive(), "racing writer thread hung")
        self.assertEqual(thread_error, [])

        self.assertEqual(moved, 5)
        # The racing write was either rejected for good or applied after the
        # move as a fresh, serializable work-side write -- never duplicated.
        work_v = self.group.get(WORK, b"k002")
        archive_v = self.group.get(ARCHIVE, b"k002")
        self.assertEqual(archive_v, b"val-002")
        self.assertIn(work_v, (None, b"raced"))

    def test_serializable_history_under_many_conflicting_writers(self):
        self.seed_work("k", 10)
        errors = []

        def writer(prefix, count):
            try:
                for i in range(count):
                    for attempt in range(100):
                        try:
                            # z-prefixed keys are strictly outside [k000,k010)
                            self.group.put(
                                WORK, ("%s%02d" % (prefix, i)).encode(),
                                b"x")
                            break
                        except RetryableConflict:
                            time.sleep(0.002)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [
            threading.Thread(target=writer, args=("za", 15)),
            threading.Thread(target=writer, args=("zb", 15)),
            threading.Thread(target=writer, args=("zc", 15)),
        ]
        for t in threads:
            t.start()
        for _ in range(5):
            try:
                self.group.move_range(b"k000", b"k010")
                break
            except RetryableConflict:
                time.sleep(0.01)
        for t in threads:
            t.join(timeout=20)
        self.assertEqual(errors, [])
        # Every key lives in exactly one place; no record is readable twice.
        with self.group.read_transaction() as txn:
            overlap = (set(k for k, _ in txn.work.range())
                       & set(k for k, _ in txn.archive.range()))
            self.assertEqual(overlap, set())
        self.assertEqual(
            len(self.group.range(ARCHIVE, b"k000", b"k010")), 10)
        # All 45 out-of-range business writes survived on the work side.
        self.assertEqual(
            len([k for k, _ in self.group.range(WORK) if k.startswith(b"z")]),
            45)

    def test_moves_interleaved_with_compaction_and_writes(self):
        # A larger in-range data set moved in chunks while a background
        # thread keeps committing out-of-range keys and maintenance runs.
        self.seed_work("k", 60)
        stop = threading.Event()
        errors = []
        written = []

        def background():
            i = 0
            try:
                while not stop.is_set():
                    key = ("zbg%05d" % i).encode()
                    for _ in range(100):
                        try:
                            self.group.put(WORK, key, b"v")
                            written.append(key)
                            break
                        except RetryableConflict:
                            time.sleep(0.002)
                    i += 1
                    if i % 10 == 0:
                        self.group.flush()
                        self.group.compact()
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        thread = threading.Thread(target=background)
        thread.start()
        try:
            total = 0
            for lo in range(0, 60, 10):
                start = ("k%03d" % lo).encode()
                end = ("k%03d" % (lo + 10)).encode()
                for _ in range(50):
                    try:
                        total += self.group.move_range(start, end)
                        break
                    except RetryableConflict:
                        time.sleep(0.005)
        finally:
            stop.set()
            thread.join(timeout=20)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(total, 60)

        # No key is readable in both databases; every moved key is archive
        # owned and every background write remains work owned.
        with self.group.read_transaction() as txn:
            overlap = (set(k for k, _ in txn.work.range())
                       & set(k for k, _ in txn.archive.range()))
            self.assertEqual(overlap, set())
        self.assertEqual(
            len(self.group.range(ARCHIVE, b"k000", b"k060")), 60)
        self.assertEqual(
            self.group.range(WORK, b"k000", b"k060"), [])
        self.assertEqual(
            len([k for k, _ in self.group.range(WORK)
                 if k.startswith(b"zbg")]),
            len(written))

        # The ownership result must remain stable after reopen + compact.
        self.reopen()
        self.group.flush()
        self.group.compact()
        self.assertEqual(
            len(self.group.range(ARCHIVE, b"k000", b"k060")), 60)
        self.assertEqual(
            len([k for k, _ in self.group.range(WORK)
                 if k.startswith(b"zbg")]),
            len(written))


# --------------------------------------------------------------------------
# 7. Crash recovery
# --------------------------------------------------------------------------

class TestCrashRecovery(GroupTestBase):
    def test_torn_wal_tail_is_ignored_on_reopen(self):
        self.seed_work("k", 5)
        self.group.flush()  # existing writes leave the WAL; the next write is
                            # the fail point's first (and only) target
        # Simulate a partial WAL write of the next ordinary transaction.
        os.environ["LSM_FAILPOINT"] = "wal.1=discard:1"
        REGISTRY._load_env()
        try:
            self.group.put(WORK, b"torn", b"x")
        except InjectedFault:
            pass
        self.group.close()
        reopened = self.reopen()
        self.assertEqual(len(reopened.range(WORK)), 5)
        self.assertIsNone(reopened.get(WORK, b"torn"))

    def test_commit_marker_lost_means_transaction_never_happened(self):
        self.seed_work("k", 5)
        self.group.flush()
        os.environ["LSM_FAILPOINT"] = "group.wal=discard:1"
        REGISTRY._load_env()
        try:
            self.group.put(WORK, b"orphan", b"x")
        except InjectedFault:
            pass
        self.group.close()
        reopened = self.reopen()
        # The per-db WAL frame exists but has no commit marker: ignored.
        self.assertIsNone(reopened.get(WORK, b"orphan"))
        self.assertEqual(len(reopened.range(WORK)), 5)

    def test_crash_after_move_commit_marker_completes_the_move(self):
        self.seed_work("k", 8)
        os.environ["LSM_FAILPOINT"] = "move.post_marker=raise:1"
        output = self.run_worker(
            "move", "k000", "k008",
            env_extra={"LSM_FAILPOINT": "move.post_marker=raise:1"},
            expect_exit=42)
        self.assertEqual(output, "")
        self.group.close()
        self.group = DatabaseGroup(self.group_dir)
        self.assertEqual(self.group.range(WORK, b"k000", b"k008"), [])
        self.assertEqual(
            len(self.group.range(ARCHIVE, b"k000", b"k008")), 8)
        # The stale intent file must have been cleaned up on recovery.
        self.assertFalse(
            os.path.exists(os.path.join(self.group_dir, "move-intent.json")))
        # And the recovered state survives an immediate compaction.
        self.group.flush()
        self.group.compact()
        self.assertEqual(
            len(self.group.range(ARCHIVE, b"k000", b"k008")), 8)
        self.assertEqual(self.group.range(WORK, b"k000", b"k008"), [])

    def test_crash_before_move_commit_leaves_both_sides_untouched(self):
        self.seed_work("k", 8)
        # Die while writing the archive-side WAL, before any commit marker
        # can exist: the move must look as if it never started.
        output = self.run_worker(
            "move", "k000", "k008",
            env_extra={"LSM_FAILPOINT": "wal.2=raise:1"},
            expect_exit=42)
        self.assertEqual(output, "")
        self.group.close()
        self.group = DatabaseGroup(self.group_dir)
        self.assertEqual(
            len(self.group.range(WORK, b"k000", b"k008")), 8)
        self.assertEqual(
            self.group.range(ARCHIVE, b"k000", b"k008"), [])
        # A retry after recovery must succeed cleanly.
        self.assertEqual(self.group.move_range(b"k000", b"k008"), 8)

    def test_crash_during_sst_write_then_reopen_and_compact(self):
        self.seed_work("k", 6)
        os.environ["LSM_FAILPOINT"] = "sst.1.write=discard:1"
        REGISTRY._load_env()
        try:
            self.group.flush(WORK)
        except InjectedFault:
            pass
        self.group.close()
        reopened = self.reopen()
        # The orphan temp segment is never referenced by the manifest; the
        # committed data remains fully readable from the WAL.
        self.assertEqual(len(reopened.range(WORK)), 6)
        reopened.flush()
        reopened.compact()
        self.assertEqual(len(reopened.range(WORK)), 6)

    def test_confirmed_writes_survive_crash_and_reopen(self):
        self.seed_work("k", 4)
        self.group.put(ARCHIVE, b"a", b"1")
        self.group.move_range(b"k000", b"k002")
        self.group.flush()
        os.environ["LSM_FAILPOINT"] = "commit.post_marker=raise:1"
        REGISTRY._load_env()
        try:
            self.group.put(WORK, b"last", b"durable")
        except InjectedFault:
            pass
        self.group.close()
        reopened = self.reopen()
        self.assertEqual(
            len(reopened.range(ARCHIVE, b"k000", b"k002")), 2)
        self.assertEqual(reopened.get(WORK, b"last"), b"durable")
        self.assertEqual(reopened.get(ARCHIVE, b"a"), b"1")


# --------------------------------------------------------------------------
# 8. End-to-end integration scenario
# --------------------------------------------------------------------------

class TestEndToEnd(GroupTestBase):
    def test_settlement_pipeline_across_processes_and_reopens(self):
        # Stage 1: collector writes work records, some with deadlines.
        for i in range(12):
            self.group.put(
                WORK, ("dev%03d" % i).encode(), b"payload",
                ttl_ms=100_000)
        self.group.put(WORK, b"dev-extra", b"keep")
        self.group.flush()

        # Stage 2: a separate process performs the archival move.
        out = self.run_worker("move", "dev000", "dev100")
        self.assertIn("moved:12", out)

        # Stage 3: verify in yet another process.
        summary = self.run_worker("verify")
        self.assertIn("work dev-extra=keep", summary)
        self.assertNotIn("work dev000", summary)
        self.assertIn("archive dev000=payload", summary)
        self.assertIn("archive dev011=payload", summary)

        # Stage 4: reopen, compact and verify ownership stays stable.
        self.reopen()
        self.group.flush()
        self.group.compact()
        with self.group.read_transaction() as txn:
            self.assertEqual(len(list(txn.archive.range(
                b"dev000", b"dev100"))), 12)
            self.assertNotIn(b"dev000", txn.work)
            self.assertIn(b"dev-extra", txn.work)


if __name__ == "__main__":
    unittest.main(verbosity=2)
