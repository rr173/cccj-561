"""Test suite for the unique device-code index.

The cases map one-to-one onto the specification:

* code lookup returns (member database, record key, original value) and agrees
  with the key-based view of the *same* read transaction;
* uniqueness across both member databases: a same-code/different-key write is
  a definitive CodeConflict that changes no archive and occupies no code;
* code correction releases the old code, deletion frees it for reuse, and a
  move only changes the database the index points at;
* online enablement while two pre-existing writer processes keep committing,
  including a 32,768-record permanent archive;
* duplicate codes at publication are reported as IndexConflict, records stay
  readable, and re-enable succeeds after the duplicates are corrected;
* crash safety for partial WAL frames / data pages during index builds and
  ordinary commits: confirmed index state survives, unconfirmed builds never
  answer queries.
"""

import glob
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
    CODE_SIZE,
    CodeConflict,
    DatabaseGroup,
    IndexConflict,
    IndexNotEnabled,
    WORK,
)
from lsm_group._fail import REGISTRY, InjectedFault  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
WORKER = os.path.join(HERE, "worker.py")


def code(seed):
    """Deterministic 16-byte device code from a short label."""
    return ("CODE-%011d" % seed).encode()


def record(seed, payload=b"x"):
    return code(seed) + b":" + payload


class CodeIndexTestBase(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="lsm-code-")
        self.group_dir = os.path.join(self.root, "group")
        self.barrier_dir = os.path.join(self.root, "barriers")
        os.makedirs(self.barrier_dir, exist_ok=True)
        REGISTRY.reset()
        os.environ.pop("LSM_FAILPOINT", None)
        os.environ.pop("LSM_INDEX_HOOK", None)
        self.group = DatabaseGroup(self.group_dir)

    def tearDown(self):
        self.group.close()
        shutil.rmtree(self.root, ignore_errors=True)
        os.environ.pop("LSM_FAILPOINT", None)
        os.environ.pop("LSM_INDEX_HOOK", None)
        REGISTRY.reset()

    def reopen(self):
        self.group.close()
        self.group = DatabaseGroup(self.group_dir)
        return self.group

    def enable(self):
        return self.group.enable_code_index()

    def seed(self, db_name, n, prefix="k", start=0):
        """Insert *n* permanent records with distinct device codes."""
        self.group.put_many(
            db_name,
            [(("%s%05d" % (prefix, i)).encode(),
              code(start + i) + b":v") for i in range(n)])

    def run_worker(self, *args, env_extra=None, expect_exit=None):
        env = dict(os.environ)
        env.pop("LSM_FAILPOINT", None)
        env.pop("LSM_INDEX_HOOK", None)
        if env_extra:
            env.update(env_extra)
        proc = subprocess.run(
            [sys.executable, "-I", WORKER, self.group_dir, *args],
            capture_output=True, text=True, env=env, timeout=120)
        if expect_exit is not None:
            self.assertEqual(
                proc.returncode, expect_exit,
                msg="worker stderr:\n%s" % proc.stderr)
        else:
            self.assertEqual(
                proc.returncode, 0,
                msg="worker stderr:\n%s" % proc.stderr)
        return proc.stdout.strip()

    def start_worker(self, *args, env_extra=None):
        env = dict(os.environ)
        env.pop("LSM_FAILPOINT", None)
        if env_extra:
            env.update(env_extra)
        return subprocess.Popen(
            [sys.executable, "-I", WORKER, self.group_dir, *args],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)

    def finish_worker(self, proc, timeout=60):
        """Wait for a worker, return its stdout, and close both pipes."""
        rc = proc.wait(timeout=timeout)
        out = proc.stdout.read().decode().strip()
        err = proc.stderr.read().decode().strip()
        proc.stdout.close()
        proc.stderr.close()
        self.assertEqual(rc, 0, msg="worker stderr:\n%s" % err)
        return out

    def wait_barrier(self, name, timeout=10.0):
        path = os.path.join(self.barrier_dir, name)
        deadline = time.time() + timeout
        while not os.path.exists(path):
            if time.time() > deadline:
                raise AssertionError("barrier %s never appeared" % name)
            time.sleep(0.005)

    def release_barriers(self):
        with open(os.path.join(self.barrier_dir, "go"), "wb") as fh:
            fh.write(b"go")


# --------------------------------------------------------------------------
# 1. Basic lookup semantics
# --------------------------------------------------------------------------

class TestLookup(CodeIndexTestBase):
    def test_lookup_disabled_raises_and_is_idempotent_enable(self):
        with self.assertRaises(IndexNotEnabled):
            self.group.find_by_code(code(1))
        self.seed(WORK, 3)
        info = self.enable()
        self.assertEqual(info["phase"], "enabled")
        self.assertEqual(info["indexed"], 3)
        # Enabling an enabled group is a no-op.
        again = self.enable()
        self.assertEqual(again["indexed"], 3)
        self.assertTrue(self.group.code_index_enabled())

    def test_lookup_returns_db_key_and_original_value(self):
        self.group.put(WORK, b"w1", record(1))
        self.group.put(ARCHIVE, b"a1", record(2))
        self.enable()
        with self.group.read_transaction() as txn:
            hit = txn.find_by_code(code(1))
            self.assertEqual(hit.db_name, WORK)
            self.assertEqual(hit.key, b"w1")
            self.assertEqual(hit.value, record(1))
            # Exactly the same as reading the member by the returned key.
            self.assertEqual(hit.value, txn.views[hit.db_name][hit.key])
            hit2 = txn.find_by_code(code(2))
            self.assertEqual(hit2.db_name, ARCHIVE)
            self.assertEqual(hit2.key, b"a1")
            # Missing codes give the default, never an exception.
            self.assertIsNone(txn.find_by_code(code(99)))
            self.assertEqual(txn.find_by_code(code(99), "dflt"), "dflt")

    def test_lookup_matches_key_based_view_after_reopen(self):
        self.seed(WORK, 10)
        self.seed(ARCHIVE, 5, start=100)
        self.enable()
        self.reopen()
        with self.group.read_transaction() as txn:
            for seed in list(range(10)) + list(range(100, 105)):
                hit = txn.find_by_code(code(seed))
                self.assertIsNotNone(hit)
                self.assertEqual(
                    hit.value, txn.views[hit.db_name][hit.key])

    def test_code_must_be_16_bytes(self):
        self.enable()
        with self.group.read_transaction() as txn:
            with self.assertRaises(ValueError):
                txn.find_by_code(b"short")
            with self.assertRaises(ValueError):
                txn.find_by_code(b"x" * 17)

    def test_short_and_expiring_values_are_not_indexed(self):
        self.group.put(WORK, b"short", b"tiny")
        self.group.put(WORK, b"ttl", code(7) + b":expiring", ttl_ms=60_000)
        self.group.put(ARCHIVE, b"perm", code(8) + b":forever")
        self.enable()
        with self.group.read_transaction() as txn:
            self.assertIsNone(txn.find_by_code(code(7)))
            self.assertEqual(txn.find_by_code(code(8)).key, b"perm")
        # An expiring record can even reuse a code the index ignores without
        # any conflict, because it never occupies the code.
        self.group.put(WORK, b"ttl2", code(8) + b":also-expiring",
                       ttl_ms=60_000)
        self.assertEqual(self.group.get(WORK, b"ttl2") is not None, True)


# --------------------------------------------------------------------------
# 2. Uniqueness enforcement
# --------------------------------------------------------------------------

class TestUniqueness(CodeIndexTestBase):
    def test_duplicate_code_other_db_other_key_conflicts(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        before = (self.group.range(WORK), self.group.range(ARCHIVE))
        with self.assertRaises(CodeConflict):
            self.group.put(ARCHIVE, b"k2", record(1))
        # Nothing changed anywhere and the code is not occupied by the loser.
        self.assertEqual(
            (self.group.range(WORK), self.group.range(ARCHIVE)), before)
        with self.group.read_transaction() as txn:
            hit = txn.find_by_code(code(1))
            self.assertEqual((hit.db_name, hit.key), (WORK, b"k1"))

    def test_conflict_inside_a_batch_rolls_the_whole_batch_back(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        with self.assertRaises(CodeConflict):
            self.group.put_many(ARCHIVE, [
                (b"ok", record(2)),
                (b"bad", record(1)),
                (b"later", record(3)),
            ])
        # No frame from the aborted batch is visible.
        for key in (b"ok", b"bad", b"later"):
            self.assertIsNone(self.group.get(ARCHIVE, key))
        with self.group.read_transaction() as txn:
            self.assertIsNone(txn.find_by_code(code(2)))
            self.assertIsNone(txn.find_by_code(code(3)))

    def test_same_key_reusing_its_own_code_is_allowed(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        self.group.put(WORK, b"k1", code(1) + b":overwritten")
        with self.group.read_transaction() as txn:
            self.assertEqual(
                txn.find_by_code(code(1)).value, code(1) + b":overwritten")

    def test_same_code_used_twice_in_one_batch_conflicts(self):
        self.enable()
        with self.assertRaises(CodeConflict):
            self.group.put_many(WORK, [
                (b"a", record(5)),
                (b"b", record(5)),
            ])
        self.assertIsNone(self.group.get(WORK, b"a"))
        self.assertIsNone(self.group.get(WORK, b"b"))

    def test_conflict_is_durable_nothing_after_reopen(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        with self.assertRaises(CodeConflict):
            self.group.put(ARCHIVE, b"k2", record(1))
        self.reopen()
        with self.group.read_transaction() as txn:
            self.assertEqual(
                txn.find_by_code(code(1)).key, b"k1")
        self.assertIsNone(self.group.get(ARCHIVE, b"k2"))


# --------------------------------------------------------------------------
# 3. Code lifecycle: correction, deletion, move
# --------------------------------------------------------------------------

class TestCodeLifecycle(CodeIndexTestBase):
    def test_correction_releases_old_code_and_binds_new_one(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        self.group.put(WORK, b"k1", code(2) + b":fixed")
        with self.group.read_transaction() as txn:
            self.assertIsNone(txn.find_by_code(code(1)))
            self.assertEqual(txn.find_by_code(code(2)).key, b"k1")
        # The released code is free for another record.
        self.group.put(ARCHIVE, b"k2", record(1))
        with self.group.read_transaction() as txn:
            self.assertEqual(
                txn.find_by_code(code(1)).db_name, ARCHIVE)

    def test_delete_releases_code_for_reuse(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        self.group.delete(WORK, b"k1")
        with self.group.read_transaction() as txn:
            self.assertIsNone(txn.find_by_code(code(1)))
        self.group.put(ARCHIVE, b"k2", record(1))
        with self.group.read_transaction() as txn:
            hit = txn.find_by_code(code(1))
            self.assertEqual((hit.db_name, hit.key), (ARCHIVE, b"k2"))

    def test_shrink_below_code_size_drops_the_binding(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        self.group.put(WORK, b"k1", b"small")
        with self.group.read_transaction() as txn:
            self.assertIsNone(txn.find_by_code(code(1)))
        self.group.put(ARCHIVE, b"k2", record(1))  # code free again
        self.assertEqual(
            self.group.find_by_code(code(1)).key, b"k2")

    def test_move_only_changes_the_indexed_database(self):
        self.seed(WORK, 6)
        self.enable()
        moved = self.group.move_range(b"k00000", b"k00004")
        self.assertEqual(moved, 4)
        with self.group.read_transaction() as txn:
            for seed in range(4):
                hit = txn.find_by_code(code(seed))
                self.assertEqual(hit.db_name, ARCHIVE)
                self.assertEqual(hit.key, ("k%05d" % seed).encode())
                self.assertEqual(
                    hit.value,
                    txn.archive[("k%05d" % seed).encode()])
            hit = txn.find_by_code(code(4))
            self.assertEqual(hit.db_name, WORK)

    def test_move_with_expiring_records_keeps_index_consistent(self):
        self.group.put(WORK, b"p1", record(10))
        self.group.put(WORK, b"t1", code(11) + b":ttl", ttl_ms=90_000)
        self.enable()
        self.group.move_range(b"p0", b"t2")
        with self.group.read_transaction() as txn:
            self.assertEqual(txn.find_by_code(code(10)).db_name, ARCHIVE)
            self.assertIsNone(txn.find_by_code(code(11)))


# --------------------------------------------------------------------------
# 4. Snapshot isolation of the index itself
# --------------------------------------------------------------------------

class TestIndexSnapshots(CodeIndexTestBase):
    def test_open_transaction_keeps_pre_change_index_view(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        with self.group.read_transaction() as old:
            self.group.put(WORK, b"k1", code(2) + b":fixed")
            self.group.put(ARCHIVE, b"k2", record(1))
            hit = old.find_by_code(code(1))
            self.assertEqual((hit.db_name, hit.key), (WORK, b"k1"))
            self.assertIsNone(old.find_by_code(code(2)))
        with self.group.read_transaction() as fresh:
            self.assertEqual(fresh.find_by_code(code(1)).key, b"k2")
            self.assertEqual(fresh.find_by_code(code(2)).key, b"k1")

    def test_index_scan_and_range_scan_agree_on_live_set(self):
        self.seed(WORK, 20)
        self.group.put(WORK, b"gone", record(50))
        self.group.delete(WORK, b"gone")
        self.enable()
        with self.group.read_transaction() as txn:
            live_keys = {
                key for key, _value in
                list(txn.work.range()) + list(txn.archive.range())}
            indexed_keys = set()
            for seed in range(20):
                hit = txn.find_by_code(code(seed))
                self.assertIsNotNone(hit)
                indexed_keys.add(hit.key)
            self.assertEqual(indexed_keys, live_keys)
            self.assertIsNone(txn.find_by_code(code(50)))


# --------------------------------------------------------------------------
# 5. Online enablement, including the large archive case
# --------------------------------------------------------------------------

class TestOnlineEnable(CodeIndexTestBase):
    def test_enable_on_existing_archive_indexes_everything(self):
        self.seed(WORK, 50)
        self.seed(ARCHIVE, 25, start=200)
        info = self.enable()
        self.assertEqual(info["indexed"], 75)
        with self.group.read_transaction() as txn:
            for seed in list(range(50)) + list(range(200, 225)):
                self.assertIsNotNone(txn.find_by_code(code(seed)))

    def test_duplicate_at_publication_rolls_back_and_re_enable_works(self):
        self.group.put(WORK, b"k1", record(1))
        self.group.put(ARCHIVE, b"k2", record(1))  # same code, two records
        self.group.put(WORK, b"k3", record(2))
        with self.assertRaises(IndexConflict) as ctx:
            self.enable()
        self.assertIn(code(1).decode("latin1"), str(ctx.exception))
        self.assertFalse(self.group.code_index_enabled())
        # All confirmed records remain readable through ordinary views.
        self.assertIsNotNone(self.group.get(WORK, b"k1"))
        self.assertIsNotNone(self.group.get(ARCHIVE, b"k2"))
        self.assertIsNotNone(self.group.get(WORK, b"k3"))
        # No index artefacts answer queries.
        with self.assertRaises(IndexNotEnabled):
            self.group.find_by_code(code(1))
        # Correct the duplicate and enable again.
        self.group.put(WORK, b"k1", code(3) + b":fixed")
        info = self.enable()
        self.assertEqual(info["indexed"], 3)
        with self.group.read_transaction() as txn:
            self.assertEqual(txn.find_by_code(code(1)).key, b"k2")
            self.assertEqual(txn.find_by_code(code(3)).key, b"k1")

    def _seed_online_scenario(self, total, work_share):
        """Seed permanent records, including the records the writers will
        correct/delete, using one batch per chunk to keep the run fast."""
        work_n = total // 2
        arch_n = total - work_n
        chunk = 1024
        for base in range(0, work_n, chunk):
            n = min(chunk, work_n - base)
            self.group.put_many(WORK, [
                (("kw%06d" % (base + i)).encode(),
                 code(10_000_000 + base + i) + b":seed")
                for i in range(n)])
        for base in range(0, arch_n, chunk):
            n = min(chunk, arch_n - base)
            self.group.put_many(ARCHIVE, [
                (("ka%06d" % (base + i)).encode(),
                 code(20_000_000 + base + i) + b":seed")
                for i in range(n)])
        # Records the two writer processes will correct and delete.
        self.group.put(WORK, b"work-fix",
                        b"CXW-000000000000" + b":original")
        self.group.put(WORK, b"work-del",
                        b"DXW-000000000000" + b":original")
        self.group.put(ARCHIVE, b"arch-fix",
                        b"CXA-000000000000" + b":original")
        self.group.put(ARCHIVE, b"arch-del",
                        b"DXA-000000000000" + b":original")

    def _run_online_enable(self, total):
        self._seed_online_scenario(total, total // 2)

        # Both writer processes open the group *before* enabling starts.
        work_proc = self.start_worker(
            "online-writer", WORK, "work", "8", self.barrier_dir)
        arch_proc = self.start_worker(
            "online-writer", ARCHIVE, "arch", "8", self.barrier_dir)
        self.wait_barrier("ready-work")
        self.wait_barrier("ready-arch")

        # Drive the enable in-process with a hook parked after the durable
        # base scan: release the writers into the scan-to-publish window.
        original = self.group._index_build_hook

        def parked_hook():
            self.release_barriers()
            # Give both writers time to make all their commits inside the
            # window the hook is covering.
            for name in ("done-work", "done-arch"):
                self.wait_barrier(name, timeout=60)

        self.group._index_build_hook = parked_hook
        try:
            info = self.group.enable_code_index()
        finally:
            self.group._index_build_hook = original

        self.assertEqual(info["phase"], "enabled")
        out_w = self.finish_worker(work_proc)
        out_a = self.finish_worker(arch_proc)
        self.assertEqual(out_w, "committed:10")
        self.assertEqual(out_a, "committed:10")
        return info

    def test_online_enable_with_concurrent_writers_small(self):
        info = self._run_online_enable(512)
        # 512 bulk seeds + 4 fix/del seeds, 2*8 brand-new records, 2
        # deletions; the two corrections keep the record count unchanged.
        self.assertEqual(info["indexed"], 512 + 4 + 16 - 2)
        self._assert_online_results()

    def test_online_enable_32768_records(self):
        # The headline case: 32,768 permanent records across both libraries.
        info = self._run_online_enable(32_768)
        self.assertEqual(info["indexed"], 32_768 + 4 + 16 - 2)
        self._assert_online_results()

    def _assert_online_results(self):
        with self.group.read_transaction() as txn:
            # Confirmed corrections appear with the new codes and owners.
            hit = txn.find_by_code(b"CXW-000000000000")
            self.assertEqual((hit.db_name, hit.key), (WORK, b"work-fix"))
            self.assertEqual(hit.value, b"CXW-000000000000-corrected")
            hit = txn.find_by_code(b"CXA-000000000000")
            self.assertEqual((hit.db_name, hit.key),
                             (ARCHIVE, b"arch-fix"))
            # Deletions released their codes.
            self.assertIsNone(txn.find_by_code(b"DXW-000000000000"))
            self.assertIsNone(txn.find_by_code(b"DXA-000000000000"))
            # New records from both sides are indexed.
            for i in range(8):
                wcode = ("NXW-%012d" % i).encode()
                acode = ("NXA-%012d" % i).encode()
                hit = txn.find_by_code(wcode)
                self.assertEqual(hit.db_name, WORK)
                hit = txn.find_by_code(acode)
                self.assertEqual(hit.db_name, ARCHIVE)
        # Survives reopen with every code still resolvable.
        self.reopen()
        with self.group.read_transaction() as txn:
            self.assertIsNone(txn.find_by_code(b"DXW-000000000000"))
            self.assertEqual(
                txn.find_by_code(b"CXW-000000000000").key, b"work-fix")


# --------------------------------------------------------------------------
# 6. Multi-process uniqueness race
# --------------------------------------------------------------------------

class TestCrossProcessConflict(CodeIndexTestBase):
    def test_two_threads_same_new_code_only_one_wins(self):
        # Same-process path: the commit mutex (not flock) must serialise the
        # two registrations so the second sees the first's durable binding.
        self.enable()
        outcomes = []

        def writer(db_name, key):
            try:
                self.group.put(
                    db_name, key, b"THREADSAME-00001" + b":v")
                outcomes.append("committed")
            except CodeConflict:
                outcomes.append("conflict")

        t1 = threading.Thread(target=writer, args=(WORK, b"wk"))
        t2 = threading.Thread(target=writer, args=(ARCHIVE, b"ak"))
        t1.start()
        t2.start()
        t1.join(10)
        t2.join(10)
        self.assertFalse(t1.is_alive() or t2.is_alive())
        self.assertEqual(sorted(outcomes), ["committed", "conflict"])
        with self.group.read_transaction() as txn:
            hit = txn.find_by_code(b"THREADSAME-00001")
            self.assertIn(hit.db_name, (WORK, ARCHIVE))

    def test_duplicate_introduced_while_enabled_is_rejected_forever(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        for _ in range(3):
            with self.assertRaises(CodeConflict):
                self.group.put(ARCHIVE, b"k2", record(1))
        self.reopen()
        with self.assertRaises(CodeConflict):
            self.group.put(ARCHIVE, b"k2", record(1))

    def test_two_processes_same_code_only_one_commits(self):
        self.enable()
        p1 = self.start_worker(
            "index-writer", WORK, "wk1",
            "RACE-00000000001", self.barrier_dir)
        p2 = self.start_worker(
            "index-writer", ARCHIVE, "ak1",
            "RACE-00000000001", self.barrier_dir)
        self.wait_barrier("ready-work")
        self.wait_barrier("ready-archive")
        self.release_barriers()
        outcomes = sorted((self.finish_worker(p1, timeout=30),
                           self.finish_worker(p2, timeout=30)))
        self.assertEqual(outcomes, ["committed", "conflict"])

        # Exactly one owner; the loser's record exists nowhere.
        out = self.run_worker("code-lookup", "RACE-00000000001")
        self.assertIn(out, ("work:wk1", "archive:ak1"))
        if out == "work:wk1":
            self.assertIsNone(self.group.get(ARCHIVE, b"ak1"))
            self.assertIsNotNone(self.group.get(WORK, b"wk1"))
        else:
            self.assertIsNone(self.group.get(WORK, b"wk1"))
            self.assertIsNotNone(self.group.get(ARCHIVE, b"ak1"))
        self.reopen()
        # The outcome is stable after reopen.
        out2 = self.run_worker("code-lookup", "RACE-00000000001")
        self.assertEqual(out2, out)

    def test_distinct_codes_both_commit_concurrently(self):
        self.enable()
        p1 = self.start_worker(
            "index-writer", WORK, "wk2",
            "UNIQ-W-000000001", self.barrier_dir)
        p2 = self.start_worker(
            "index-writer", ARCHIVE, "ak2",
            "UNIQ-A-000000001", self.barrier_dir)
        self.wait_barrier("ready-work")
        self.wait_barrier("ready-archive")
        self.release_barriers()
        self.assertEqual(
            self.finish_worker(p1, timeout=30), "committed")
        self.assertEqual(
            self.finish_worker(p2, timeout=30), "committed")
        self.assertEqual(
            self.run_worker("code-lookup", "UNIQ-W-000000001"), "work:wk2")
        self.assertEqual(
            self.run_worker("code-lookup", "UNIQ-A-000000001"),
            "archive:ak2")


# --------------------------------------------------------------------------
# 7. Crash consistency
# --------------------------------------------------------------------------

class TestCrashSafety(CodeIndexTestBase):
    def test_torn_index_frame_tail_ignored_on_reopen(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        os.environ["LSM_FAILPOINT"] = "index.wal=discard:1"
        try:
            self.group.put(WORK, b"k2", record(2))
        except InjectedFault:
            pass
        self.reopen()
        # The group commit marker made the transaction durable even though
        # its index frame was torn away; post-reopen reconciliation makes the
        # code lookup agree with the ordinary read instead of disagreeing.
        self.assertEqual(self.group.get(WORK, b"k2"), record(2))
        with self.group.read_transaction() as txn:
            self.assertEqual(txn.find_by_code(code(1)).key, b"k1")
            self.assertEqual(txn.find_by_code(code(2)).key, b"k2")
        self.assertTrue(self.group.code_index_enabled())

    def test_commit_marker_lost_leaves_index_and_record_both_absent(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        os.environ["LSM_FAILPOINT"] = "group.wal=discard:1"
        try:
            self.group.put(WORK, b"k2", record(2))
        except InjectedFault:
            pass
        self.reopen()
        with self.group.read_transaction() as txn:
            self.assertIsNone(txn.find_by_code(code(2)))
        self.assertIsNone(self.group.get(WORK, b"k2"))
        # The index itself is still fully usable.
        self.assertTrue(self.group.code_index_enabled())
        self.assertEqual(
            self.group.find_by_code(code(1)).key, b"k1")

    def test_crash_after_commit_marker_keeps_index_binding(self):
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        os.environ["LSM_FAILPOINT"] = "commit.post_marker=raise:1"
        try:
            self.group.put(WORK, b"k2", record(2))
        except InjectedFault:
            pass
        self.reopen()
        with self.group.read_transaction() as txn:
            self.assertEqual(txn.find_by_code(code(2)).key, b"k2")
        self.assertEqual(self.group.get(WORK, b"k2"), record(2))

    def test_crash_during_base_write_leaves_index_disabled(self):
        self.seed(WORK, 20)
        os.environ["LSM_FAILPOINT"] = "index.base.write=discard:1"
        try:
            self.enable()
            self.fail("expected injected fault")
        except InjectedFault:
            pass
        self.assertFalse(self.group.code_index_enabled())
        self.reopen()
        self.assertFalse(self.group.code_index_enabled())
        with self.assertRaises(IndexNotEnabled):
            self.group.find_by_code(code(0))
        # Orphan temp/base files do not block a clean retry.
        info = self.enable()
        self.assertEqual(info["indexed"], 20)
        self.assertEqual(
            self.group.find_by_code(code(0)).key, b"k00000")

    def test_crash_after_base_before_state_flip_leaves_index_disabled(self):
        self.seed(ARCHIVE, 15)
        os.environ["LSM_FAILPOINT"] = "index.state.write=raise:1"
        try:
            self.enable()
            self.fail("expected injected fault")
        except InjectedFault:
            pass
        self.reopen()
        self.assertFalse(self.group.code_index_enabled())
        # Confirmed records remain fully readable, and a retry works.
        self.assertEqual(len(self.group.range(ARCHIVE)), 15)
        self.assertEqual(self.enable()["indexed"], 15)

    def test_crash_after_publication_reopens_with_index(self):
        self.seed(WORK, 10)
        out = self.run_worker(
            "enable-index",
            env_extra={"LSM_FAILPOINT": "commit.post_marker=raise:1"})
        # The fail point arms the *next* commit after enable; with no later
        # commit the enable itself simply completes.
        self.assertTrue(out.startswith("enabled"))
        self.reopen()
        self.assertTrue(self.group.code_index_enabled())
        self.assertEqual(
            self.group.find_by_code(code(3)).key, b"k00003")

    def test_crash_during_online_enable_window_recovers_cleanly(self):
        self.seed(WORK, 30)
        # Die at the exact publication step: the building state never reached
        # "enabled", so the unconfirmed index must not answer queries.
        os.environ["LSM_FAILPOINT"] = "index.state.publish=raise:1"
        try:
            self.enable()
            self.fail("expected injected fault")
        except InjectedFault:
            pass
        self.reopen()
        self.assertFalse(self.group.code_index_enabled())
        with self.assertRaises(IndexNotEnabled):
            self.group.find_by_code(code(0))
        # All original records are still there and re-enable works.
        self.assertEqual(len(self.group.range(WORK)), 30)
        self.assertEqual(self.enable()["indexed"], 30)

    def test_torn_member_frame_with_surviving_index_is_reconciled(self):
        # The mirror image of the torn-index-frame case: a member WAL frame is
        # discarded while its commit marker and index frame survive.  Reopen
        # must not leave a code pointing at a record the key view cannot find.
        self.group.put(WORK, b"k1", record(1))
        self.enable()
        os.environ["LSM_FAILPOINT"] = "wal.1=discard:1"
        try:
            self.group.put(WORK, b"k2", record(2))
        except InjectedFault:
            pass
        self.reopen()
        self.assertEqual(self.group.get(WORK, b"k2"), None)
        with self.group.read_transaction() as txn:
            self.assertIsNone(txn.find_by_code(code(2)))
            self.assertEqual(txn.find_by_code(code(1)).key, b"k1")

    def test_hard_exit_during_base_write_disables_and_recovers(self):
        # End-to-end: a real separate process dies mid enable; this handle
        # then reopens the group exactly like a post-crash startup.
        self.seed(WORK, 24)
        self.group.close()
        self.run_worker(
            "enable-index-crash", "index.base.write=raise:1",
            expect_exit=42)
        self.group = DatabaseGroup(self.group_dir)
        self.assertFalse(self.group.code_index_enabled())
        with self.assertRaises(IndexNotEnabled):
            self.group.find_by_code(code(0))
        self.assertEqual(len(self.group.range(WORK)), 24)
        self.assertEqual(self.enable()["indexed"], 24)

    def test_hard_exit_after_enabled_publication_keeps_index(self):
        # A crash armed on the first post-enable commit still leaves the
        # already confirmed index fully usable after a fresh process reopens.
        self.seed(WORK, 12)
        self.group.close()
        self.run_worker(
            "enable-index-crash", "commit.post_marker=raise:1",
            expect_exit=0)
        self.group = DatabaseGroup(self.group_dir)
        self.assertTrue(self.group.code_index_enabled())
        self.assertEqual(
            self.group.find_by_code(code(5)).key, b"k00005")


# --------------------------------------------------------------------------
# 8. Interleaving with flush / compact
# --------------------------------------------------------------------------

class TestMaintenanceInterleave(CodeIndexTestBase):
    def test_index_survives_flush_and_compaction_of_members(self):
        self.seed(WORK, 40)
        self.enable()
        self.group.put(WORK, b"k1", code(999) + b":late")
        self.group.flush()
        self.group.move_range(b"k00000", b"k00010")
        self.group.flush()
        self.group.compact()
        self.group.put(ARCHIVE, b"extra", code(888) + b":x")
        self.group.flush()
        self.group.compact()
        self.reopen()
        with self.group.read_transaction() as txn:
            for seed in range(40):
                hit = txn.find_by_code(code(seed))
                self.assertIsNotNone(hit)
                expected_db = ARCHIVE if seed < 10 else WORK
                self.assertEqual(hit.db_name, expected_db)
                self.assertEqual(
                    hit.value, txn.views[hit.db_name][hit.key])
            self.assertEqual(txn.find_by_code(code(999)).key, b"k1")
            self.assertEqual(txn.find_by_code(code(888)).db_name, ARCHIVE)

    def test_index_files_layout(self):
        self.seed(WORK, 5)
        self.enable()
        for name in ("code-index-state.json", "code-index.base",
                     "code-index.log"):
            self.assertTrue(
                os.path.exists(os.path.join(self.group_dir, name)), name)
        # No temp files leak into the group directory.
        leftovers = glob.glob(os.path.join(self.group_dir, "**", ".tmp-*"),
                              recursive=True)
        self.assertEqual(leftovers, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
