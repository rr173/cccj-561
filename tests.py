import os
import sys
import tempfile
import threading
import time
import unittest

try:
    import lsm
except ImportError:
    sys.stderr.write('Unable to import `lsm`. Make sure it is properly '
                     'installed.\n')
    sys.stderr.flush()
    raise

import subprocess


def b(s):
    return s.encode('utf-8') if not isinstance(s, bytes) else s


class BaseTestLSM(unittest.TestCase):
    def setUp(self):
        self.filename = tempfile.mktemp()
        self.db = lsm.LSM(self.filename)

    def tearDown(self):
        if self.db.is_open:
            while self.db.transaction_depth > 0:
                self.db.rollback(False)
            self.db.close()
        if os.path.exists(self.filename):
            os.unlink(self.filename)

    def assertMissing(self, key):
        self.assertRaises(KeyError, lambda: self.db[key])

    def assertBEqual(self, lhs, rhs):
        if isinstance(lhs, list):
            if lhs and isinstance(lhs[0], tuple):
                self.assertEqual(lhs, [tuple(b(si) for si in i)
                                       for i in rhs])
            else:
                self.assertEqual(lhs, [b(i) for i in rhs])
        else:
            self.assertEqual(lhs, b(rhs))


class TestLSM(BaseTestLSM):
    def test_db_open_close(self):
        self.db['foo'] = b('bar')

    def test_dict_api(self):
        self.db['k1'] = 'v1'
        self.db['k2'] = 'v2'
        self.db['k3'] = 'v3'
        self.assertBEqual(self.db['k1'], 'v1')
        self.assertBEqual(self.db['k3'], 'v3')
        self.assertMissing('k4')

        del self.db['k1']
        self.assertMissing('k1')

        # No error is raised trying to delete a key that doesn't exist.
        del self.db['k1']

        self.assertTrue('k2' in self.db)
        self.assertFalse('k1' in self.db)

        self.assertBEqual(self.db['k22', lsm.SEEK_GE], 'v3')
        self.assertBEqual(self.db['k22', lsm.SEEK_LE], 'v2')

        self.db.update({'foo': 'bar', 'nug': 'nizer'})
        self.assertBEqual(self.db['foo'], 'bar')
        self.assertBEqual(self.db['nug'], 'nizer')

    def test_keys_values(self):
        for i in range(1, 5):
            self.db['k%s' % i] = 'v%s' % i

        keys = [key for key in self.db.keys()]
        self.assertBEqual(keys, ['k1', 'k2', 'k3', 'k4'])

        keys = [key for key in self.db.keys(True)]
        self.assertBEqual(keys, ['k4', 'k3', 'k2', 'k1'])

        values = [value for value in self.db.values()]
        self.assertBEqual(values, ['v1', 'v2', 'v3', 'v4'])

        values = [value for value in self.db.values(True)]
        self.assertBEqual(values, ['v4', 'v3', 'v2', 'v1'])

    def test_fetch(self):
        self.db['k1'] = 'v1'
        self.db['k2'] = 'v2'
        self.db['k3'] = 'v3'
        self.assertBEqual(self.db.fetch('k2'), 'v2')
        self.assertBEqual(self.db.fetch('k2', lsm.SEEK_LE), 'v2')
        self.assertBEqual(self.db.fetch('k2', lsm.SEEK_GE), 'v2')

        self.assertRaises(KeyError, self.db.fetch, 'k22')
        self.assertBEqual(self.db.fetch('k22', lsm.SEEK_LE), 'v2')
        self.assertBEqual(self.db.fetch('k22', lsm.SEEK_GE), 'v3')

    def test_fetch_bulk(self):
        self.db.update({'k1': 'v1', 'k2': 'v2', 'k3': 'v3', 'k4': 'v4'})
        res = self.db.fetch_bulk(['k1', 'k2', 'k3', 'kx'])
        self.assertEqual(res, {'k1': b'v1', 'k2': b'v2', 'k3': b'v3'})

        res = self.db.fetch_bulk(['k4'])
        self.assertEqual(res, {'k4': b'v4'})

        res = self.db.fetch_bulk(['foo', 'bar'])
        self.assertEqual(res, {})

    def assertIterEqual(self, i, expected):
        self.assertBEqual(list(i), expected)

    def test_fetch_range(self):
        results = []
        for i in range(1, 10):
            self.db['k%s' % i] = 'v%s' % i
            results.append(('k%s' % i, 'v%s' % i))

        res = self.db['k2':'k5']
        self.assertIterEqual(res, [
            ('k2', 'v2'),
            ('k3', 'v3'),
            ('k4', 'v4'),
            ('k5', 'v5'),
        ])

        # Empty start.
        res = self.db[:'k3']
        self.assertIterEqual(res, [
            ('k1', 'v1'),
            ('k2', 'v2'),
            ('k3', 'v3'),
        ])

        # Empty end.
        res = self.db['k7':]
        self.assertIterEqual(res, [
            ('k7', 'v7'),
            ('k8', 'v8'),
            ('k9', 'v9'),
        ])

        # Missing end.
        res = self.db['k7':'k88']
        self.assertIterEqual(res, [
            ('k7', 'v7'),
            ('k8', 'v8'),
        ])

        # Missing start.
        res = self.db['k33':'k5']
        self.assertIterEqual(res, [
            ('k4', 'v4'),
            ('k5', 'v5'),
        ])

        # Start exceeds highest key.
        res = self.db['xx':'yy']
        self.assertIterEqual(res, [])

        res = self.db['xx':]
        self.assertIterEqual(res, [])

        # End preceds lowest key.
        res = self.db['aa':'bb']
        self.assertIterEqual(res, [])

        res = self.db[:'bb']
        self.assertIterEqual(res, [])

        res = self.db[:]
        self.assertIterEqual(res, results)

    def test_fetch_range_reverse(self):
        results = []
        for i in range(1, 10):
            self.db['k%s' % i] = 'v%s' % i
            results.append(('k%s' % i, 'v%s' % i))

        res = self.db['k5':'k2':True]
        self.assertIterEqual(res, [
            ('k5', 'v5'),
            ('k4', 'v4'),
            ('k3', 'v3'),
            ('k2', 'v2'),
        ])

        # Empty end.
        res = self.db['k7'::True]
        self.assertIterEqual(res, [
            ('k9', 'v9'),
            ('k8', 'v8'),
            ('k7', 'v7'),
        ])

        # Empty start.
        res = self.db[:'k3':True]
        self.assertIterEqual(res, [
            ('k3', 'v3'),
            ('k2', 'v2'),
            ('k1', 'v1'),
        ])

        # Missing start.
        res = self.db['k88':'k7':True]
        self.assertIterEqual(res, [
            ('k8', 'v8'),
            ('k7', 'v7'),
        ])

        # Missing end.
        res = self.db['k5':'k33':True]
        self.assertIterEqual(res, [
            ('k5', 'v5'),
            ('k4', 'v4'),
        ])

        # End exceeds highest key.
        res = self.db[:'xx':True]
        self.assertIterEqual(res, list(reversed(results)))

        # Start exceeds highest key.
        res = self.db['yy':'xx':True]
        self.assertIterEqual(res, [])

        res = self.db['xx'::True]
        self.assertIterEqual(res, [])

        # End preceds lowest key.
        res = self.db['bb':'aa':True]
        self.assertIterEqual(res, [])

        res = self.db[:'bb':True]
        self.assertIterEqual(res, [])

        # Missing both.
        res = self.db[::True]
        self.assertIterEqual(res, list(reversed(results)))

    def test_fetch_range_implicit(self):
        for i in range(1, 10):
            self.db['k%s' % i] = 'v%s' % i

        self.assertIterEqual(self.db['k7':'k4'], [
            ('k7', 'v7'),
            ('k6', 'v6'),
            ('k5', 'v5'),
            ('k4', 'v4'),
        ])

        self.assertIterEqual(self.db['k4':'k7'], [
            ('k4', 'v4'),
            ('k5', 'v5'),
            ('k6', 'v6'),
            ('k7', 'v7'),
        ])

    def test_delete_range(self):
        for i in range(1, 10):
            self.db['k%s' % i] = 'v%s' % i

        # delete_range does not include the start/end keys.
        del self.db['k3':'k7']
        self.assertBEqual(self.db['k3'], 'v3')
        self.assertBEqual(self.db['k7'], 'v7')

        for key in ['k4', 'k5', 'k6']:
            self.assertMissing(key)

        # Missing start key.
        del self.db['k4':'k8']
        self.assertBEqual(self.db['k8'], 'v8')
        self.assertMissing('k7')

        # Invalid start key.
        del self.db['k0':'k2']
        self.assertBEqual(self.db['k2'], 'v2')
        self.assertMissing('k1')

        self.assertBEqual(self.db['k9'], 'v9')

        # Invalid end key.
        del self.db['k8':'xx']
        self.assertMissing('k9')

        # Invalid start and end keys low.
        del self.db['aa':'bb']

        with self.db.cursor() as cursor:
            accum = [val for val in cursor]
        self.assertBEqual(accum, [
            ('k2', 'v2'),
            ('k3', 'v3'),
            ('k8', 'v8'),
        ])

        # Invalid start and end keys high.
        del self.db['xx':'yy']

        with self.db.cursor() as cursor:
            accum = [val for val in cursor]
        self.assertBEqual(accum, [
            ('k2', 'v2'),
            ('k3', 'v3'),
            ('k8', 'v8'),
        ])

    def test_iter_database(self):
        for i in range(1, 5):
            self.db['k%s' % i] = 'v%s' % i

        items = list(self.db)
        self.assertIterEqual(items, [
            ('k1', 'v1'),
            ('k2', 'v2'),
            ('k3', 'v3'),
            ('k4', 'v4'),
        ])

        items = list(reversed(self.db))
        self.assertIterEqual(items, [
            ('k4', 'v4'),
            ('k3', 'v3'),
            ('k2', 'v2'),
            ('k1', 'v1'),
        ])

    def test_incr(self):
        self.assertEqual(self.db.incr('i0'), 1)
        self.assertEqual(self.db.incr('i0'), 2)
        self.assertEqual(self.db.incr('i0'), 3)

    def test_data_types(self):
        key = b('k\xe2\x80\x941')
        self.db[key] = key
        ret = self.db[key]
        self.assertEqual(ret, key)

        self.assertRaises(KeyError, lambda: self.db[1])
        self.assertRaises(KeyError, lambda: self.db[1.0])
        self.assertRaises(TypeError, lambda: self.db.insert(key, None))


class TestTransactions(BaseTestLSM):
    def assertDepth(self, value):
        self.assertEqual(self.db.transaction_depth, value)

    def test_transaction_apis(self):
        self.db.begin()
        self.db['k1'] = 'v1'
        self.assertTrue(self.db.rollback(keep_transaction=True))
        self.assertDepth(1)
        self.assertMissing('k1')

        self.db['k2'] = 'v2'
        self.assertTrue(self.db.rollback(keep_transaction=False))
        self.assertDepth(0)
        self.assertMissing('k2')

        # Cannot commit, no transaction is open.
        self.assertFalse(self.db.commit())

        # Cannot rollback, no transaction is open.
        self.assertFalse(self.db.rollback())

        self.db.begin()  # 1.
        self.db['k1'] = 'v1'

        self.db.begin()  # 2.
        self.db['k1'] = 'v1-1'
        self.db.rollback()
        self.assertBEqual(self.db['k1'], 'v1')
        self.assertDepth(2)
        self.db['k1'] = 'v1-2'
        self.db.commit()

        self.assertDepth(1)
        self.db.rollback(False)
        self.assertMissing('k1')
        self.assertDepth(0)

    def test_transaction_context_manager(self):
        with self.db.transaction():
            self.db['k1'] = 'v1'
            self.assertDepth(1)

        self.assertBEqual(self.db['k1'], 'v1')
        self.assertDepth(0)

        with self.db.transaction() as txn:
            self.db['k2'] = 'v2'
            self.assertTrue(txn.rollback())
            self.assertDepth(1)

            self.db['k3'] = 'v3'
            self.assertTrue(txn.rollback())
            self.assertDepth(1)

            self.db['k4'] = 'v4'

        self.assertDepth(0)
        self.assertMissing('k2')
        self.assertMissing('k3')
        self.assertBEqual(self.db['k4'], 'v4')

    def test_transaction_nesting(self):
        with self.db.transaction() as txn1:
            with self.db.transaction() as txn2:
                self.db['k0'] = 'v0'

                with self.db.transaction() as txn3:
                    self.db['k1'] = 'v1'
                    del self.db['k0']
                    self.assertDepth(3)
                    txn3.rollback()

                self.assertMissing('k1')
                self.assertBEqual(self.db['k0'], 'v0')
                self.db['k2'] = 'v2'
                del self.db['k0']

            self.db['k3'] = 'v3'
            self.assertDepth(1)

        self.assertMissing('k0')
        self.assertMissing('k1')
        self.assertBEqual(self.db['k2'], 'v2')
        self.assertBEqual(self.db['k3'], 'v3')

    def test_transaction_nesting_2(self):
        with self.db.transaction() as txn1:
            self.db['k1'] = 'v1'
            with self.db.transaction() as txn2:
                self.db['k2'] = 'v2'
                txn2.commit()

                self.db['k2'] = 'v2-1'

                with self.db.transaction() as txn3:
                    self.db['k2'] = 'v2-2'
                    txn3.rollback()

                self.assertBEqual(self.db['k2'], 'v2-1')
                txn2.rollback()

            self.assertBEqual(self.db['k2'], 'v2')

        self.assertDepth(0)
        self.assertBEqual(self.db['k1'], 'v1')
        self.assertBEqual(self.db['k2'], 'v2')

    def test_transaction_decorator(self):
        class FuncError(Exception):
            pass

        @self.db.transaction()
        def txn_func(error_out=False, **kwargs):
            for key, value in kwargs.items():
                self.db[key] = value
            if error_out:
                raise FuncError()

        txn_func(k1='v1', k2='v2')
        self.assertBEqual(self.db['k1'], 'v1')
        self.assertBEqual(self.db['k2'], 'v2')

        self.assertRaises(FuncError, txn_func, error_out=True, k1='v1-1')
        self.assertBEqual(self.db['k1'], 'v1')
        self.assertBEqual(self.db['k2'], 'v2')


class TestCursors(BaseTestLSM):
    def setUp(self):
        super(TestCursors, self).setUp()
        self.db['bb'] = 'bbb'
        self.db['gg'] = 'ggg'
        self.db['aa'] = 'aaa'
        self.db['dd'] = 'ddd'
        self.db['zz'] = 'zzz'
        self.db['ee'] = 'eee'
        self.db['bbb'] = 'bbb'

    def test_cursor_simple(self):
        with self.db.cursor() as cursor:
            items = list(cursor)

        self.assertBEqual(items, [
            ('aa', 'aaa'),
            ('bb', 'bbb'),
            ('bbb', 'bbb'),
            ('dd', 'ddd'),
            ('ee', 'eee'),
            ('gg', 'ggg'),
            ('zz', 'zzz'),
        ])

    def test_cursor_reversed(self):
        with self.db.cursor(True) as cursor:
            items = list(cursor)

        self.assertBEqual(items, [
            ('zz', 'zzz'),
            ('gg', 'ggg'),
            ('ee', 'eee'),
            ('dd', 'ddd'),
            ('bbb', 'bbb'),
            ('bb', 'bbb'),
            ('aa', 'aaa'),
        ])

    def test_seek_and_iterate(self):
        with self.db.cursor() as cursor:
            cursor.seek('dd', lsm.SEEK_GE)
            items = list(cursor)

        self.assertBEqual(items, [
            ('dd', 'ddd'),
            ('ee', 'eee'),
            ('gg', 'ggg'),
            ('zz', 'zzz'),
        ])

        with self.db.cursor() as cursor:
            cursor.seek('dd', lsm.SEEK_EQ)
            try:
                cursor.next()
            except Exception as exc:
                if (sys.version_info > (3,0)):
                    self.assertEqual(exc.args[0], 'Misuse')
                else:
                    self.assertEqual(exc.message, 'Misuse')
            else:
                raise AssertionError('Mis-use exception not raised.')

    def test_seek_and_iterate_reverse(self):
        with self.db.cursor(True) as cursor:
            cursor.seek('dd', lsm.SEEK_LE)
            items = list(cursor)

        self.assertBEqual(items, [
            ('dd', 'ddd'),
            ('bbb', 'bbb'),
            ('bb', 'bbb'),
            ('aa', 'aaa'),
        ])

        with self.db.cursor() as cursor:
            cursor.seek('dd', lsm.SEEK_EQ)
            try:
                cursor.previous()
            except Exception as exc:
                if (sys.version_info > (3,0)):
                    self.assertEqual(exc.args[0], 'Misuse')
                else:
                    self.assertEqual(exc.message, 'Misuse')
            else:
                raise AssertionError('Mis-use exception not raised.')

    def test_seek_missing(self):
        with self.db.cursor() as cursor:
            self.assertRaises(KeyError, cursor.seek, 'missing')

        with self.db.cursor(True) as cursor:
            self.assertRaises(KeyError, cursor.seek, 'missing')

    def test_seek_missing_for_iteration(self):
        with self.db.cursor() as cursor:
            cursor.seek('cccc', lsm.SEEK_GE)
            self.assertBEqual(cursor.key(), 'dd')
            self.assertBEqual(cursor.value(), 'ddd')

            items = [item for item in cursor]
            self.assertBEqual(items, [
                ('dd', 'ddd'),
                ('ee', 'eee'),
                ('gg', 'ggg'),
                ('zz', 'zzz'),
            ])

        with self.db.cursor(True) as cursor:
            cursor.seek('cccc', lsm.SEEK_LE)
            self.assertBEqual(cursor.key(), 'bbb')
            self.assertBEqual(cursor.value(), 'bbb')

            items = [item for item in cursor]
            self.assertBEqual(items, [
                ('bbb', 'bbb'),
                ('bb', 'bbb'),
                ('aa', 'aaa'),
            ])

    def test_fetch_until(self):
        with self.db.cursor() as cursor:
            cursor.seek('bbb', lsm.SEEK_GE)
            items = [item for item in cursor.fetch_until('ee')]

        self.assertBEqual(items, [
            ('bbb', 'bbb'),
            ('dd', 'ddd'),
            ('ee', 'eee'),
        ])

        # Invalid end key.
        with self.db.cursor() as cursor:
            cursor.seek('bbb', lsm.SEEK_GE)
            items = [item for item in cursor.fetch_until('ef')]

        self.assertBEqual(items, [
            ('bbb', 'bbb'),
            ('dd', 'ddd'),
            ('ee', 'eee'),
        ])

        # Invalid start key.
        with self.db.cursor() as cursor:
            cursor.seek('cccc', lsm.SEEK_GE)
            items = [item for item in cursor.fetch_until('foo')]

        self.assertBEqual(items, [
            ('dd', 'ddd'),
            ('ee', 'eee'),
        ])

        # Start key precedes lowest key.
        with self.db.cursor() as cursor:
            cursor.seek('a', lsm.SEEK_GE)
            items = [item for item in cursor.fetch_until('bx')]

        self.assertBEqual(items, [
            ('aa', 'aaa'),
            ('bb', 'bbb'),
            ('bbb', 'bbb'),
        ])

        # End with key that exceeds highest key.
        with self.db.cursor() as cursor:
            cursor.seek('dd', lsm.SEEK_GE)
            items = [item for item in cursor.fetch_until('zzzzzz')]

        self.assertBEqual(items, [
            ('dd', 'ddd'),
            ('ee', 'eee'),
            ('gg', 'ggg'),
            ('zz', 'zzz'),
        ])

    def test_fetch_range(self):
        with self.db.cursor() as cursor:
            items = [item for item in cursor.fetch_range('bb', 'ee')]

        self.assertBEqual(items, [
            ('bb', 'bbb'),
            ('bbb', 'bbb'),
            ('dd', 'ddd'),
            ('ee', 'eee'),
        ])

        with self.db.cursor() as cursor:
            items = [item for item in cursor.fetch_range('a', 'cc')]

        self.assertBEqual(items, [
            ('aa', 'aaa'),
            ('bb', 'bbb'),
            ('bbb', 'bbb'),
        ])

        with self.db.cursor() as cursor:
            items = [item for item in cursor.fetch_range('foo', 'zzzz')]

        self.assertBEqual(items, [
            ('gg', 'ggg'),
            ('zz', 'zzz'),
        ])

        with self.db.cursor() as cursor:
            items = [item for item in cursor.fetch_range('zzzz', 'zzzzz')]

        self.assertEqual(items, [])

        with self.db.cursor() as cursor:
            items = [item for item in cursor.fetch_range('a', 'aA')]

        self.assertEqual(items, [])

        with self.db.cursor() as cursor:
            items = [item for item in cursor.fetch_range('eee', 'ba')]

        self.assertBEqual(items, [
            ('bb', 'bbb'),
            ('bbb', 'bbb'),
            ('dd', 'ddd'),
            ('ee', 'eee'),
        ])

    def test_fetch_range_reverse(self):
        with self.db.cursor(True) as cursor:
            items = [item for item in cursor.fetch_range('ee', 'bb')]

        self.assertBEqual(items, [
            ('ee', 'eee'),
            ('dd', 'ddd'),
            ('bbb', 'bbb'),
            ('bb', 'bbb'),
        ])

        with self.db.cursor(True) as cursor:
            items = [item for item in cursor.fetch_range('cc', 'a')]

        self.assertBEqual(items, [
            ('bbb', 'bbb'),
            ('bb', 'bbb'),
            ('aa', 'aaa'),
        ])

        with self.db.cursor(True) as cursor:
            items = [item for item in cursor.fetch_range('zzzz', 'foo')]

        self.assertBEqual(items, [
            ('zz', 'zzz'),
            ('gg', 'ggg'),
        ])

        with self.db.cursor(True) as cursor:
            items = [item for item in cursor.fetch_range('zzzzz', 'zzzz')]

        self.assertEqual(items, [])

        with self.db.cursor(True) as cursor:
            items = [item for item in cursor.fetch_range('aA', 'a')]

        self.assertEqual(items, [])

        with self.db.cursor(True) as cursor:
            items = [item for item in cursor.fetch_range('ba', 'eee')]

        self.assertBEqual(items, [
            ('ee', 'eee'),
            ('dd', 'ddd'),
            ('bbb', 'bbb'),
            ('bb', 'bbb'),
        ])

    def test_cursor_consumed(self):
        for reverse in (False, True):
            with self.db.cursor(reverse=reverse) as cursor:
                l1 = [item for item in cursor]
                l2 = [item for item in cursor]
                if reverse:
                    cursor.last()
                else:
                    cursor.first()
                k1 = [key for key in cursor.keys()]
                k2 = [key for key in cursor.keys()]
                if reverse:
                    cursor.last()
                else:
                    cursor.first()
                v1 = [value for value in cursor.values()]
                v2 = [value for value in cursor.values()]

            self.assertTrue(len(l1) == 7)
            self.assertEqual(l2, [])
            self.assertTrue(len(k1) == 7)
            self.assertEqual(k2, [])
            self.assertTrue(len(v1) == 7)
            self.assertEqual(v2, [])

    def test_keys_and_values(self):
        t_keys = ['aa', 'bb', 'bbb', 'dd', 'ee', 'gg', 'zz']
        t_values = ['aaa', 'bbb', 'bbb', 'ddd', 'eee', 'ggg', 'zzz']

        with self.db.cursor() as cursor:
            keys = [key for key in cursor.keys()]
            cursor.first()
            values = [value for value in cursor.values()]

        self.assertBEqual(keys, t_keys)
        self.assertBEqual(values, t_values)

        with self.db.cursor(True) as cursor:
            keys = [key for key in cursor.keys()]
            cursor.last()
            values = [value for value in cursor.values()]

        self.assertBEqual(keys, list(reversed(t_keys)))
        self.assertBEqual(values, list(reversed(t_values)))


class TestLSMOptions(BaseTestLSM):
    def test_no_open(self):
        db = lsm.LSM('test.lsm', open_database=False)
        self.assertFalse(db.is_open)
        self.assertFalse(os.path.exists('test.lsm'))

    def test_default_options(self):
        self.assertEqual(self.db.page_size, 4096)
        self.assertEqual(self.db.block_size, 1024)
        self.assertEqual(self.db.multiple_processes, 1)
        self.assertEqual(self.db.readonly, 0)
        self.assertEqual(self.db.write_safety, 1)
        self.assertEqual(self.db.autoflush, 1024)
        self.assertEqual(self.db.autowork, 1)
        self.assertEqual(self.db.automerge, 4)
        self.assertEqual(self.db.autocheckpoint, 2048)
        #self.assertTrue(self.db.mmap in (0, 1))
        self.assertEqual(self.db.transaction_log, 1)

    def test_file_options(self):
        self.db.close()
        os.unlink(self.filename)

        db = lsm.LSM(self.filename, page_size=1024, block_size=4096)
        self.assertEqual(db.page_size, 1024)
        self.assertEqual(db.block_size, 4096)

        # Page and block cannot be modified after creation.
        def set_page():
            db.page_size = 8192
        def set_block():
            db.block_size = 8192
        self.assertRaises(ValueError, set_page)
        self.assertRaises(ValueError, set_block)

        # We can, however, alter the safety level at any time.
        self.assertEqual(db.write_safety, lsm.SAFETY_NORMAL)
        db.write_safety = lsm.SAFETY_FULL
        self.assertEqual(db.write_safety, lsm.SAFETY_FULL)

        for i in range(10):
            db['k%s' % i] = 'v%s' % i

        self.assertBEqual(db['k0'], 'v0')
        self.assertBEqual(db['k9'], 'v9')
        db.close()

        db2 = lsm.LSM(self.filename, page_size=1024, block_size=4096,
                      mmap=0, transaction_log=False, write_safety=0,
                      multiple_processes=False)
        self.assertEqual(db2.page_size, 1024)
        self.assertEqual(db2.block_size, 4096)
        self.assertEqual(db2.mmap, 0)
        self.assertEqual(db2.transaction_log, 0)
        self.assertEqual(db2.write_safety, 0)
        self.assertEqual(db2.multiple_processes, 0)
        self.assertBEqual(db2['k0'], 'v0')
        self.assertBEqual(db2['k9'], 'v9')
        db2.close()

    def test_multithreading(self):
        def create_entries_thread(low, high):
            for i in range(low, high):
                self.db['k%02d' % i] = 'v%s' % i

        threads = []
        for i in range(8):
            threads.append(threading.Thread(
                target=create_entries_thread,
                args=(i * 10, i * 10 + 10)))

        [t.start() for t in threads]
        [t.join() for t in threads]

        keys = [key for key in self.db.keys()]
        self.assertEqual(len(keys), 80)
        self.assertBEqual(keys[0], 'k00')
        self.assertBEqual(keys[-1], 'k79')

        expected = ['k%02d' % i for i in range(80)]
        self.assertBEqual(keys, expected)


class TestLSMInfo(BaseTestLSM):
    def test_lsm_info(self):
        self.db.close()

        # Page size is 1KB. The change feed is disabled here because this
        # test pins the exact page counts of the storage engine's write
        # path; feed capture deliberately adds pages (see the companion
        # test below).
        db = lsm.LSM(self.filename, page_size=1024, autocheckpoint=4,
                     change_feed=False)

        w0 = db.pages_written()
        r0 = db.pages_read()
        c0 = db.checkpoint_size()
        self.assertEqual(w0, 0)
        self.assertEqual(r0, 0)
        self.assertEqual(c0, 0)

        data = '0' * 1024
        for i in range(1024):
            db[str(i)] = data
            r = db[str(i)]

        w1 = db.pages_written()
        r1 = db.pages_read()
        c1 = db.checkpoint_size()
        self.assertEqual(w1, 974)
        self.assertEqual(r1, 0)  # Not sure why not increasing...
        self.assertEqual(c1, 0)

    def test_lsm_info_with_change_feed(self):
        # The durable change feed stores each committed write, so a workload
        # captured into the feed naturally writes more pages than the same
        # workload with capture disabled. Verify both are sane and that
        # disabling the feed reproduces the legacy page count exactly.
        self.db.close()
        db = lsm.LSM(self.filename, page_size=1024, autocheckpoint=4,
                     change_feed=False)
        data = '0' * 1024
        for i in range(1024):
            db[str(i)] = data
            r = db[str(i)]
        self.assertEqual(db.pages_written(), 974)
        db.close()

        feed_filename = tempfile.mktemp()
        try:
            fed = lsm.LSM(feed_filename, page_size=1024, autocheckpoint=4)
            for i in range(1024):
                fed[str(i)] = data
                r = fed[str(i)]
            self.assertGreater(fed.pages_written(), 974)
            fed.close()
        finally:
            if os.path.exists(feed_filename):
                os.unlink(feed_filename)


class TestTTL(BaseTestLSM):
    def test_basic_expiry_point_lookup(self):
        # ttl_ms is measured from the successful commit.
        self.db.insert('short', b'v', ttl_ms=120)
        self.db['long'] = (b'v2', 60_000)
        self.db['perm'] = b'v3'

        self.assertBEqual(self.db['short'], 'v')
        self.assertTrue('short' in self.db)
        # expire_at reports an absolute deadline and a positive remaining ttl.
        expires, remaining = self.db.expire_at('long')
        self.assertGreater(expires, 0)
        self.assertGreater(remaining, 0)
        self.assertEqual(self.db.expire_at('perm'), (0, -1))

        time.sleep(0.25)
        # A new read transaction treats the expired value as absent.
        self.assertMissing('short')
        self.assertFalse('short' in self.db)
        self.assertIsNone(self.db.expire_at('short'))
        self.assertBEqual(self.db['long'], 'v2')
        self.assertBEqual(self.db['perm'], 'v3')

    def test_expiry_excluded_from_ranges_and_cursors(self):
        self.db['a'] = (b'A', 60)
        self.db['b'] = b'B'
        self.db['c'] = (b'C', 60)
        self.db['d'] = b'D'
        time.sleep(0.15)

        self.assertEqual([k for k, _ in self.db], [b'b', b'd'])
        self.assertEqual(list(self.db.keys()), [b'b', b'd'])
        self.assertEqual(list(self.db.keys(reverse=True)), [b'd', b'b'])
        self.assertEqual(
            [k for k, _ in self.db[b'a':b'z']], [b'b', b'd'])
        with self.db.cursor() as cursor:
            cursor.first()
            self.assertBEqual(cursor.key(), 'b')
            cursor.last()
            self.assertBEqual(cursor.key(), 'd')
        # Approximate seeks skip expired neighbours.
        self.assertBEqual(self.db[b'a', lsm.SEEK_GE], 'B')
        self.assertBEqual(self.db[b'c', lsm.SEEK_LE], 'B')

    def test_overwrite_expired_key_uses_new_deadline(self):
        self.db['k'] = (b'old', 60)
        time.sleep(0.15)
        self.assertMissing('k')
        # Replacing an expired key must give the new value a fresh deadline.
        self.db['k'] = (b'new', 60_000)
        time.sleep(0.1)
        self.assertBEqual(self.db['k'], 'new')
        # A non-expiring overwrite removes the deadline entirely.
        self.db['k'] = b'forever'
        time.sleep(0.05)
        self.assertBEqual(self.db['k'], 'forever')
        self.assertEqual(self.db.expire_at('k'), (0, -1))

    def test_delete_respects_expiration(self):
        self.db['gone'] = (b'x', 60_000)
        del self.db['gone']
        self.assertMissing('gone')
        # Deleting an already-expired key is harmless.
        self.db['ghost'] = (b'x', 60)
        time.sleep(0.15)
        del self.db['ghost']
        self.assertMissing('ghost')

    def test_rollback_discards_ttl_changes(self):
        self.db['k'] = b'before'
        with self.assertRaises(RuntimeError):
            with self.db.transaction():
                self.db['k'] = (b'after', 60_000)
                self.db['added'] = (b'x', 60_000)
                raise RuntimeError('abort')
        self.assertBEqual(self.db['k'], 'before')
        self.assertMissing('added')

    def test_nested_transaction_commit_time(self):
        # All records in one top-level transaction share a commit base.
        with self.db.transaction():
            self.db['x'] = (b'1', 10_000)
            with self.db.transaction():
                self.db['y'] = (b'2', 10_000)
        ex, _ = self.db.expire_at('x')
        ey, _ = self.db.expire_at('y')
        self.assertEqual(ex, ey)

    def test_persistence_across_reopen(self):
        self.db['persist'] = (b'p', 60_000)
        self.db['evict'] = (b'e', 60)
        self.db['keep'] = b'k'
        self.db.flush()
        filename = self.filename
        self.db.close()

        time.sleep(0.15)
        db2 = lsm.LSM(filename)
        self.assertBEqual(db2['persist'], 'p')
        self.assertBEqual(db2['keep'], 'k')
        self.assertRaises(KeyError, lambda: db2['evict'])
        db2.close()

    def test_read_transaction_snapshot_is_stable(self):
        self.db['k1'] = (b'v1', 200)
        self.db['k2'] = (b'v2', 200)
        self.db['k3'] = b'v3'
        with self.db.cursor() as cursor:
            cursor.first()
            first = {}
            while True:
                first[cursor.key()] = cursor.value()
                try:
                    cursor.next()
                except StopIteration:
                    break
            time.sleep(0.3)  # k1/k2 physically expire.
            cursor.first()
            second = {}
            while True:
                second[cursor.key()] = cursor.value()
                try:
                    cursor.next()
                except StopIteration:
                    break
            self.assertEqual(first, second)
        # After the read transaction closes, expiry is observed.
        self.assertMissing('k1')
        self.assertMissing('k2')
        self.assertBEqual(self.db['k3'], 'v3')


class TestVacuum(BaseTestLSM):
    def _size(self):
        return os.path.getsize(self.filename)

    def test_vacuum_removes_expired_and_reclaims(self):
        big = 512 * 1024
        self.db['exp1'] = (os.urandom(big), 100)
        self.db['exp2'] = (os.urandom(big), 100)
        self.db['live1'] = os.urandom(big)
        self.db.flush()
        for _ in range(200):
            if self.db.work(1) == 0:
                break
        self.db.checkpoint(0)
        before = self._size()

        time.sleep(0.2)
        removed = self.db.vacuum()
        self.assertGreaterEqual(removed, 2)
        after = self._size()
        self.assertLess(after, before)

        self.assertMissing('exp1')
        self.assertMissing('exp2')
        self.assertEqual(len(self.db['live1']), big)

        # Reopen: live remains, expired never resurfaces.
        filename = self.filename
        self.db.close()
        db2 = lsm.LSM(filename)
        self.assertEqual(len(db2['live1']), big)
        self.assertRaises(KeyError, lambda: db2['exp1'])
        db2.close()

    def test_vacuum_idempotent(self):
        for i in range(4):
            self.db['k%d' % i] = (b'v', 100)
        time.sleep(0.15)
        self.assertEqual(self.db.vacuum(), 4)
        # A second vacuum finds nothing expired and does not error.
        self.assertEqual(self.db.vacuum(), 0)
        self.assertEqual(list(self.db), [])


class TestChangeFeed(BaseTestLSM):
    def changes(self, sub):
        return [[(c.op, c.key, c.value) for c in batch]
                for batch in sub.pending()]

    def test_transaction_becomes_one_batch(self):
        self.db['k1'] = b'v1'
        with self.db.transaction():
            self.db['k2'] = b'v2'
            self.db['k3'] = b'v3'
            del self.db['k1']
        sub = self.db.change_subscription('c')
        batches = self.changes(sub)
        self.assertEqual(len(batches), 2)
        self.assertEqual(batches[0], [(b'put', b'k1', b'v1')])
        self.assertEqual(batches[1], [
            (b'put', b'k2', b'v2'),
            (b'put', b'k3', b'v3'),
            (b'delete', b'k1', None),
        ])

    def test_rollback_is_invisible(self):
        self.db['k'] = b'before'
        with self.assertRaises(RuntimeError):
            with self.db.transaction():
                self.db['k'] = b'after'
                self.db['added'] = b'x'
                raise RuntimeError('abort')
        sub = self.db.change_subscription('c')
        batches = self.changes(sub)
        self.assertEqual(batches, [[(b'put', b'k', b'before')]])
        self.assertBEqual(self.db['k'], 'before')

    def test_nested_rollback_is_invisible(self):
        self.db['k'] = b'v0'
        with self.db.transaction():
            self.db['k'] = b'v1'
            with self.db.transaction():
                self.db['k'] = b'v2'
                self.db['inner'] = b'y'
                self.db.rollback(False)
        sub = self.db.change_subscription('c')
        batches = self.changes(sub)
        self.assertEqual(batches, [
            [(b'put', b'k', b'v0')],
            [(b'put', b'k', b'v1')],
        ])
        self.assertMissing('inner')

    def test_position_and_replay(self):
        self.db['a'] = b'1'
        self.db['b'] = b'2'
        sub = self.db.change_subscription('c')
        b1 = sub.poll()
        self.assertEqual([c.key for c in b1], [b'a'])
        sub.ack(b1)
        # Unacked batch is replayed after reopen, acked one is not.
        filename = self.filename
        self.db.close()
        db2 = lsm.LSM(filename)
        sub2 = db2.change_subscription('c')
        self.assertEqual([[c.key for c in b] for b in sub2.pending()],
                         [[b'b']])
        b2 = sub2.poll()
        sub2.ack(b2)
        self.assertIsNone(sub2.poll())
        db2.close()
        self.db.open()
        self.assertEqual(list(self.db.change_subscription('c').pending()),
                         [])

    def test_ack_persists_across_reopen(self):
        for i in range(4):
            self.db['k%d' % i] = b'v'
        sub = self.db.change_subscription('acct')
        for _ in range(2):
            sub.ack(sub.poll())
        pos = sub.position
        filename = self.filename
        self.db.close()
        db2 = lsm.LSM(filename)
        sub2 = db2.change_subscription('acct')
        self.assertEqual(sub2.position, pos)
        remaining = [c.key for b in sub2.pending() for c in b]
        self.assertEqual(remaining, [b'k2', b'k3'])
        db2.close()
        self.db.open()

    def test_acknowledged_never_again(self):
        self.db['a'] = b'1'
        self.db['b'] = b'2'
        sub = self.db.change_subscription('c')
        first = sub.poll()
        sub.ack(first)
        second = sub.poll()
        sub.ack(second)
        self.assertIsNone(sub.poll())
        # A freshly opened subscription also sees nothing pending.
        sub2 = self.db.change_subscription('c')
        self.assertEqual(list(sub2.pending()), [])

    def test_internal_records_hidden(self):
        self.db['a'] = b'1'
        self.db['b'] = b'2'
        # Ordinary reads expose only user data, even though the feed is
        # stored in the same database.
        self.assertEqual([k for k in self.db.keys()], [b'a', b'b'])
        self.assertEqual(list(self.db), [(b'a', b'1'), (b'b', b'2')])
        with self.db.cursor() as cursor:
            self.assertEqual([k for k, _ in cursor], [b'a', b'b'])
        self.assertMissing(b'\x00\x01lsmChg' + b'\x00' * 8)

    def test_reserved_keyspace_protected(self):
        magic = b'\x00\x01lsmChg' + b'\x00' * 8
        self.assertRaises(KeyError, self.db.insert, magic, b'x')
        self.assertRaises(KeyError, lambda: self.db.delete(magic))
        self.db['a'] = b'1'
        self.db['z'] = b'2'
        self.assertRaises(KeyError, lambda: self.db.delete_range(b'\x00',
                                                                  b'z'))
        # Ordinary broad range deletes still work and keep the feed intact.
        del self.db['a':'z']
        self.assertBEqual(self.db['a'], '1')
        self.assertBEqual(self.db['z'], '2')

    def test_ttl_reports_user_value_and_expiry(self):
        self.db['t'] = (b'payload', 60_000)
        self.db['perm'] = b'forever'
        sub = self.db.change_subscription('c')
        changes = {c.key: c for batch in sub.pending() for c in batch}
        # The committed value is reported without its internal TTL
        # envelope, and its absolute deadline is exposed separately.
        self.assertEqual(changes[b't'].value, b'payload')
        self.assertGreater(changes[b't'].expires_at, 0)
        self.assertEqual(changes[b'perm'].expires_at, 0)

    def test_expiry_does_not_fake_changes(self):
        self.db['temp'] = (b'x', 60)
        sub = self.db.change_subscription('c')
        batch = sub.poll()
        sub.ack(batch)
        time.sleep(0.15)
        self.assertMissing('temp')
        # Reading, scanning, or vacuuming an expired value must not invent
        # user changes.
        self.db.vacuum()
        self.assertEqual(list(sub.pending()), [])
        self.assertEqual(list(self.db.change_subscription('c').pending()), [])

    def test_change_feed_can_be_disabled(self):
        self.db.close()
        filename = tempfile.mktemp()
        try:
            db = lsm.LSM(filename, change_feed=False)
            db['a'] = b'1'
            self.assertEqual(list(db.change_subscription('c').pending()), [])
            db.close()
        finally:
            if os.path.exists(filename):
                os.unlink(filename)
        self.db.open()

    def test_changes_from_several_connections(self):
        filename = self.filename
        other = lsm.LSM(filename)
        try:
            self.db['a'] = b'1'
            other['b'] = b'2'
            with other.transaction():
                other['c'] = b'3'
        finally:
            other.close()
        sub = self.db.change_subscription('c')
        batches = self.changes(sub)
        self.assertEqual([[(c[1], c[2]) for c in batch]
                          for batch in batches], [
            [(b'a', b'1')],
            [(b'b', b'2')],
            [(b'c', b'3')],
        ])

    def test_vacuum_preserves_feed(self):
        for i in range(20):
            self.db['k%02d' % i] = b'v' * 512
        sub = self.db.change_subscription('c')
        # Do not ack: a maintenance pass must not drop pending changes.
        self.db.vacuum()
        keys = [c.key for batch in sub.pending() for c in batch]
        self.assertEqual(keys, [b'k%02d' % i for i in range(20)])


class TestChangeFeedRecovery(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.filename = os.path.join(self.dir, 'test.ldb')

    def tearDown(self):
        for name in os.listdir(self.dir):
            try:
                os.unlink(os.path.join(self.dir, name))
            except OSError:
                pass
        os.rmdir(self.dir)

    def _spawn(self, script, *args):
        env = dict(os.environ)
        env['PYTHONPATH'] = os.path.dirname(os.path.abspath(lsm.__file__))
        return subprocess.Popen([sys.executable, '-c', script] + list(args),
                                env=env)

    def test_complete_batches_after_torn_log(self):
        # A writer commits several three-write transactions and then dies
        # abruptly, leaving the write-ahead log unflushed. Corrupting the
        # tail simulates a record torn by power loss.
        script = (
            'import os, sys, lsm\n'
            'db = lsm.LSM(sys.argv[1], write_safety=0, autocheckpoint=0,\n'
            '             autowork=0, autoflush=1000000)\n'
            'for i in range(1000):\n'
            '    db.begin()\n'
            '    db["a"] = b"A"\n'
            '    db["b"] = b"B"\n'
            '    db["c"] = b"C"\n'
            '    db.commit()\n'
            '    if i == 40:\n'
            '        os._exit(7)\n')
        proc = self._spawn(script, self.filename)
        self.assertEqual(proc.wait(), 7)
        log = self.filename + '-log'
        size = os.path.getsize(log)
        with open(log, 'r+b') as f:
            f.truncate(size - 5)
        shm = self.filename + '-shm'
        if os.path.exists(shm):
            os.unlink(shm)

        db = lsm.LSM(self.filename)
        try:
            sub = db.change_subscription('c')
            batches = list(sub.pending())
            self.assertTrue(batches)
            # No partial transaction is ever observed, and each surviving
            # batch is a complete three-write commit.
            for batch in batches:
                self.assertEqual([c.key for c in batch], [b'a', b'b', b'c'])
            self.assertEqual(db['a'], b'A')
        finally:
            db.close()

    def test_concurrent_writers_and_maintenance(self):
        n = 60
        writer = (
            'import sys, time, lsm\n'
            'db = lsm.LSM(sys.argv[1], autoflush=64)\n'
            'n = int(sys.argv[2])\n'
            'i = 0\n'
            'while i < n:\n'
            '    try:\n'
            '        db.begin()\n'
            '    except IOError:\n'
            '        time.sleep(0.001); continue\n'
            '    db["k%d" % (i % 7)] = b"v"\n'
            '    db.delete("k%d" % ((i + 3) % 7))\n'
            '    try:\n'
            '        db.commit()\n'
            '    except IOError:\n'
            '        db.rollback(False); continue\n'
            '    i += 1\n'
            'db.close()\n')
        maintainer = (
            'import sys, time, lsm\n'
            'db = lsm.LSM(sys.argv[1], autoflush=64)\n'
            'end = time.time() + 1.0\n'
            'while time.time() < end:\n'
            '    try:\n'
            '        db.vacuum()\n'
            '    except Exception:\n'
            '        pass\n'
            'db.close()\n')

        seed = lsm.LSM(self.filename)
        for i in range(20):
            seed['k%d' % i] = b'seed'
        # Acknowledge the seed writes so the assertions below only cover the
        # concurrent writers' transactions.
        seed_sub = seed.change_subscription('c')
        for batch in seed_sub.pending():
            seed_sub.ack(batch)
        seed.close()

        procs = [self._spawn(writer, self.filename, str(n))
                 for _ in range(2)]
        procs.append(self._spawn(maintainer, self.filename))
        for proc in procs:
            self.assertEqual(proc.wait(), 0)

        db = lsm.LSM(self.filename)
        try:
            sub = db.change_subscription('c')
            count = 0
            last = sub.position - 1
            for batch in sub.pending():
                seqs = [c.sequence for c in batch]
                # Commit order is preserved and each transaction appears
                # exactly once, as one complete two-write batch.
                self.assertGreater(seqs[0], last)
                self.assertEqual(len(batch), 2)
                last = seqs[-1]
                count += len(batch)
            # Two writers, each committing n two-write transactions.
            self.assertEqual(count, 2 * n * 2)
        finally:
            db.close()


if __name__ == '__main__':
    unittest.main(argv=sys.argv)
