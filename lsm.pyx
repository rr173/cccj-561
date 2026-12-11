# cython: language_level=3
from cpython.bytes cimport PyBytes_AsStringAndSize
from cpython.bytes cimport PyBytes_Check
from cpython.unicode cimport PyUnicode_AsUTF8String
from cpython.unicode cimport PyUnicode_Check
from cpython.version cimport PY_MAJOR_VERSION
import struct
import sys
import time

try:
    from os import fsencode
except ImportError:
    try:
        from sys import getfilesystemencoding as _getfsencoding
    except ImportError:
        _fsencoding = 'utf-8'
    else:
        _fsencoding = _getfsencoding()
    fsencode = lambda s: s.encode(_fsencoding)


cdef extern from "src/lsm.h" nogil:
    ctypedef struct lsm_db
    ctypedef struct lsm_env
    ctypedef struct lsm_cursor
    ctypedef struct lsm_file

    ctypedef long long int lsm_i64

    cdef int LSM_LOCK_UNLOCK = 0
    cdef int LSM_LOCK_SHARED = 1
    cdef int LSM_LOCK_EXCL = 2

    cdef int LSM_OK = 0
    cdef int LSM_ERROR = 1
    cdef int LSM_BUSY = 5
    cdef int LSM_NOMEM = 7
    cdef int LSM_READONLY = 8
    cdef int LSM_IOERR = 10
    cdef int LSM_CORRUPT = 11
    cdef int LSM_FULL = 13
    cdef int LSM_CANTOPEN = 14
    cdef int LSM_PROTOCOL = 15
    cdef int LSM_MISUSE = 21
    cdef int LSM_MISMATCH = 50

    # Connections.
    cdef int lsm_new(lsm_env *env, lsm_db **ppDb)
    cdef int lsm_close(lsm_db *pDb)
    cdef int lsm_open(lsm_db *pDb, const char *zFilename)

    cdef int lsm_config(lsm_db *pDb, int verb, ...)

    cdef int LSM_CONFIG_AUTOFLUSH = 1
    cdef int LSM_CONFIG_PAGE_SIZE = 2
    cdef int LSM_CONFIG_SAFETY = 3
    cdef int LSM_CONFIG_BLOCK_SIZE = 4
    cdef int LSM_CONFIG_AUTOWORK = 5
    cdef int LSM_CONFIG_MMAP = 7
    cdef int LSM_CONFIG_USE_LOG = 8
    cdef int LSM_CONFIG_AUTOMERGE = 9
    cdef int LSM_CONFIG_MAX_FREELIST = 10
    cdef int LSM_CONFIG_MULTIPLE_PROCESSES = 11
    cdef int LSM_CONFIG_AUTOCHECKPOINT = 12
    cdef int LSM_CONFIG_SET_COMPRESSION = 13
    cdef int LSM_CONFIG_GET_COMPRESSION = 14
    cdef int LSM_CONFIG_SET_COMPRESSION_FACTORY = 15
    cdef int LSM_CONFIG_READONLY = 16

    cdef int LSM_SAFETY_OFF =0
    cdef int LSM_SAFETY_NORMAL =1
    cdef int LSM_SAFETY_FULL =2

    # Query for operational statistics.
    cdef int lsm_info(lsm_db *pDb, int verb, ...)

    cdef int LSM_INFO_NWRITE = 1
    cdef int LSM_INFO_NREAD = 2
    cdef int LSM_INFO_DB_STRUCTURE = 3
    cdef int LSM_INFO_LOG_STRUCTURE = 4
    cdef int LSM_INFO_ARRAY_STRUCTURE = 5
    cdef int LSM_INFO_PAGE_ASCII_DUMP = 6
    cdef int LSM_INFO_PAGE_HEX_DUMP = 7
    cdef int LSM_INFO_FREELIST = 8
    cdef int LSM_INFO_ARRAY_PAGES = 9
    cdef int LSM_INFO_CHECKPOINT_SIZE = 10
    cdef int LSM_INFO_TREE_SIZE = 11
    cdef int LSM_INFO_FREELIST_SIZE = 12
    cdef int LSM_INFO_COMPRESSION_ID = 13

    # Transactions.
    cdef int lsm_begin(lsm_db *pDb, int iLevel)
    cdef int lsm_commit(lsm_db *pDb, int iLevel)
    cdef int lsm_rollback(lsm_db *pDb, int iLevel)

    # Writing to the database.
    cdef int lsm_insert(lsm_db *pDb, const void *pKey, int nKey, const void *pVal, int nVal)
    cdef int lsm_delete(lsm_db *pDb, const void *pKey, int nKey)
    cdef int lsm_delete_range(lsm_db *pDb, const void *pKey, int nKey, const void *pKey2, int nKey2)

    cdef int lsm_work(lsm_db *pDb, int nMerge, int nKB, int *pnWrite)
    cdef int lsm_flush(lsm_db *pDb)
    cdef int lsm_checkpoint(lsm_db *pDb, int *pNumKBWritten)
    cdef int lsm_compact_truncate(lsm_db *pDb)

    # Cursors.
    cdef int lsm_csr_open(lsm_db *pDb, lsm_cursor **ppCsr)
    cdef int lsm_csr_close(lsm_cursor *pCsr)
    cdef int lsm_csr_drain_cache(lsm_db *pDb)

    # CAPI: Positioning Database Cursors
    #
    # If the fourth parameter is LSM_SEEK_EQ, LSM_SEEK_GE or LSM_SEEK_LE,
    # this function searches the database for an entry with key (pKey/nKey).
    # If an error occurs, an LSM error code is returned. Otherwise, LSM_OK.
    #
    # If no error occurs and the requested key is present in the database, the
    # cursor is left pointing to the entry with the specified key. Or, if the
    # specified key is not present in the database the state of the cursor
    # depends on the value passed as the final parameter, as follows:
    #
    # LSM_SEEK_EQ:
    #   The cursor is left at EOF (invalidated). A call to lsm_csr_valid()
    #   returns non-zero.
    #
    # LSM_SEEK_LE:
    #   The cursor is left pointing to the largest key in the database that
    #   is smaller than (pKey/nKey). If the database contains no keys smaller
    #   than (pKey/nKey), the cursor is left at EOF.
    #
    # LSM_SEEK_GE:
    #   The cursor is left pointing to the smallest key in the database that
    #   is larger than (pKey/nKey). If the database contains no keys larger
    #   than (pKey/nKey), the cursor is left at EOF.
    #
    # If the fourth parameter is LSM_SEEK_LEFAST, this function searches the
    # database in a similar manner to LSM_SEEK_LE, with two differences:
    #
    # Even if a key can be found (the cursor is not left at EOF), the
    # lsm_csr_value() function may not be used (attempts to do so return
    # LSM_MISUSE).
    #
    # The key that the cursor is left pointing to may be one that has
    # been recently deleted from the database. In this case it is
    # guaranteed that the returned key is larger than any key currently
    # in the database that is less than or equal to (pKey/nKey).
    #
    # LSM_SEEK_LEFAST requests are intended to be used to allocate database
    # keys.
    cdef int LSM_SEEK_LEFAST = -2
    cdef int LSM_SEEK_LE = -1
    cdef int LSM_SEEK_EQ = 0
    cdef int LSM_SEEK_GE = 1

    cdef int lsm_csr_seek(lsm_cursor *pCsr, const void *pKey, int nKey, int eSeek)

    cdef int lsm_csr_first(lsm_cursor *pCsr)
    cdef int lsm_csr_last(lsm_cursor *pCsr)

    # Advance the specified cursor to the next or previous key in the database.
    # Return LSM_OK if successful, or an LSM error code otherwise.
    #
    # Functions lsm_csr_seek(), lsm_csr_first() and lsm_csr_last() are "seek"
    # functions. Whether or not lsm_csr_next and lsm_csr_prev may be called
    # successfully also depends on the most recent seek function called on
    # the cursor. Specifically:
    #
    # At least one seek function must have been called on the cursor.
    # To call lsm_csr_next(), the most recent call to a seek function must
    # have been either lsm_csr_first() or a call to lsm_csr_seek() specifying
    # LSM_SEEK_GE.
    # To call lsm_csr_prev(), the most recent call to a seek function must
    # have been either lsm_csr_first() or a call to lsm_csr_seek() specifying
    # LSM_SEEK_GE.
    #
    # Otherwise, if the above conditions are not met when lsm_csr_next or
    # lsm_csr_prev is called, LSM_MISUSE is returned and the cursor position
    # remains unchanged.
    cdef int lsm_csr_next(lsm_cursor *pCsr)
    cdef int lsm_csr_prev(lsm_cursor *pCsr)

    cdef int lsm_csr_valid(lsm_cursor *pCsr)
    cdef int lsm_csr_key(lsm_cursor *pCsr, const void **ppKey, int *pnKey)
    cdef int lsm_csr_value(lsm_cursor *pCsr, const void **ppVal, int *pnVal)

    # If no error occurs, this function compares the database key passed via
    # the pKey/nKey arguments with the key that the cursor passed as the first
    # argument currently points to. If the cursors key is less than, equal to
    # or greater than pKey/nKey, *piRes is set to less than, equal to or greater
    # than zero before returning. LSM_OK is returned in this case.
    #
    # Or, if an error occurs, an LSM error code is returned and the final
    # value of *piRes is undefined. If the cursor does not point to a valid
    # key when this function is called, LSM_MISUSE is returned.
    cdef int lsm_csr_cmp(lsm_cursor *pCsr, const void *pKey, int nKey, int *piRes)


cdef dict EXC_MAPPING = {
    LSM_NOMEM: MemoryError,
    LSM_READONLY: IOError,
    LSM_IOERR: IOError,
    LSM_CORRUPT: IOError,
    LSM_FULL: IOError,
    LSM_CANTOPEN: IOError,
    LSM_BUSY: IOError,
}

cdef dict EXC_MESSAGE_MAPPING = {
    LSM_ERROR: 'Error',
    LSM_BUSY: 'Busy',
    LSM_NOMEM: 'Out of memory',
    LSM_READONLY: 'Database is read-only',
    LSM_IOERR: 'Unspecified IO error',
    LSM_CORRUPT: 'Database is corrupt',
    LSM_FULL: 'Storage device is full',
    LSM_CANTOPEN: 'Cannot open database',
    LSM_PROTOCOL: 'Protocol error',
    LSM_MISUSE: 'Misuse',
    LSM_MISMATCH: 'Mismatch',
}


# ---------------------------------------------------------------------------
# Per-record expiration (TTL) record format
#
# Values written without a TTL are stored exactly as given so that databases
# created by older versions and plain (non-expiring) values remain byte for
# byte compatible.
#
# A value that carries an expiration time is wrapped in an envelope:
#
#   TTL_MAGIC (8 bytes) + uint64 big-endian expires_at_ms + raw_user_value
#
# ``expires_at_ms`` is an absolute wall-clock time in milliseconds since the
# Unix epoch. It is fixed at the moment the writing transaction commits, so it
# is unaffected by later reads, other processes, or the time it takes to flush
# the record to disk. A value is considered expired when the frozen read time
# (see LSM._read_now_ms) is greater than or equal to ``expires_at_ms``.
# ---------------------------------------------------------------------------
cdef bytes TTL_MAGIC = b'\x01lsmttl\x01'
cdef int TTL_HEADER_LEN = 8 + 8        # 8 byte magic + 8 byte uint64 expiry
cdef long long TTL_NO_EXPIRE = -1
cdef long long TTL_MS_PER_SEC = 1000

cdef inline long long _now_ms():
    return <long long>(time.time() * TTL_MS_PER_SEC)

cdef inline bytes ttl_wrap(bytes raw, long long expires_ms):
    return TTL_MAGIC + struct.pack('>Q', expires_ms) + raw

cdef inline bint ttl_is_envelope(bytes stored) except -1:
    return (stored is not None and len(stored) >= TTL_HEADER_LEN
            and stored[:8] == TTL_MAGIC)

cdef inline long long ttl_expiry(bytes stored):
    """Return the absolute expiration (ms) of an envelope, or TTL_NO_EXPIRE."""
    if ttl_is_envelope(stored):
        return struct.unpack('>Q', stored[8:TTL_HEADER_LEN])[0]
    return TTL_NO_EXPIRE

cdef inline bytes ttl_unwrap(bytes stored):
    if ttl_is_envelope(stored):
        return stored[TTL_HEADER_LEN:]
    return stored

cdef inline bint ttl_record_live(bytes stored, long long now_ms):
    """True if the stored record is visible at time ``now_ms``."""
    cdef long long expires = ttl_expiry(stored)
    return expires == TTL_NO_EXPIRE or expires > now_ms

# ---------------------------------------------------------------------------
# Durable change feed (persistent subscription to committed transactions)
#
# The feed is stored *inside* the LSM database, in a reserved key range, so
# that it shares the data's write-ahead log and MVCC snapshot:
#
#   * A feed record is inserted in the very same top-level write transaction
#     as the user writes it describes.  It therefore becomes visible at the
#     moment the transaction commits, survives reopen, and is rolled back
#     (or dropped by log recovery) together with the user data.  Readers can
#     never observe an uncommitted or partial batch.
#   * Every feed record key is
#
#         CHANGE_MAGIC (16 bytes) + uint64 big-endian sequence number
#
#     The sequence numbers are allocated under the writer lock, so they
#     follow global commit order even with several writer processes.
#   * Every recorded user operation of one top-level transaction carries the
#     same 64-bit group id (the sequence number of the first record).  The
#     reader reassembles all records of a group into one batch.
#
# A consumer's acknowledgement is another reserved record
#
#         ACK_MAGIC + subscription name  ->  uint64 big-endian sequence
#
# Both key ranges are hidden from every ordinary read API (point lookups,
# ordered traversal, cursors, keys()/values(), vacuum's maintenance scan).
# They are ordinary user-topic records as far as the storage engine is
# concerned, which is what makes them crash-safe without any engine change.
# ---------------------------------------------------------------------------
cdef bytes CHANGE_MAGIC = b'\x00\x01lsmChg'
cdef bytes ACK_MAGIC = b'\x00\x01lsmSub'
cdef bytes CHANGE_RECORD_PREFIX = b'CHG1'
cdef int CHANGE_SEQ_LEN = 8
cdef int CHANGE_KEY_LEN = 16          # 8 byte magic + 8 byte sequence
cdef int CHANGE_MAGIC_LEN = 8
cdef int CHANGE_HDR_LEN = 4 + 8 + 1 + 8 + 4 + 4  # 'CHG1',group,op,expiry,klen,vlen
cdef int CHANGE_OP_PUT = 1
cdef int CHANGE_OP_DELETE = 2
cdef int CHANGE_OP_DELETE_RANGE = 3

cdef inline bint is_internal_key(bytes key):
    """True for change-feed / subscription bookkeeping keys."""
    return (key is not None and
            (key[:CHANGE_MAGIC_LEN] == CHANGE_MAGIC or
             key[:CHANGE_MAGIC_LEN] == ACK_MAGIC))

cdef inline bint _range_hits_internal(bytes start, bytes end):
    """True if the open interval (start, end) can contain a reserved key.

    The feed and subscription records live in two well-known ranges at the
    very bottom of the keyspace, so a range delete only affects them if its
    bounds straddle one of them."""
    if start is None or end is None:
        return True
    if start >= end:
        return False
    return (start < _prefix_end(CHANGE_MAGIC) and
            end > CHANGE_MAGIC) or \
           (start < _prefix_end(ACK_MAGIC) and end > ACK_MAGIC)

cdef inline bytes _prefix_end(bytes prefix):
    """Smallest key greater than every key having ``prefix`` as a prefix."""
    cdef int last = <int>(<unsigned char>prefix[len(prefix) - 1])
    return prefix[:-1] + bytes([last + 1])

cdef inline bytes feed_key(long long seq):
    return CHANGE_MAGIC + struct.pack('>Q', seq)

cdef inline bytes _cursor_raw_key(lsm_cursor *pcursor):
    cdef:
        char *k
        int klen
    lsm_csr_key(pcursor, <const void **>(&k), &klen)
    return k[:klen]

cdef inline bytes ack_key(bytes name):
    return ACK_MAGIC + name

cdef inline bint record_visible(bytes key, bytes stored, long long now_ms):
    """True if a stored record is an ordinary, live user record.

    Bookkeeping records (change-feed and subscription entries) are never
    visible through the public read API."""
    return not is_internal_key(key) and ttl_record_live(stored, now_ms)

cdef inline encode_change_record(long long group, int op,
                                 long long expires_ms,
                                 bytes key, bytes value):
    cdef bytes bval = value if value is not None else b''
    cdef unsigned int vlen = 0xFFFFFFFF if op == CHANGE_OP_DELETE else len(bval)
    return (CHANGE_RECORD_PREFIX + struct.pack('>Q', group) +
            bytes([op]) + struct.pack('>Q', expires_ms) +
            struct.pack('>I', len(key)) + struct.pack('>I', vlen) +
            key + bval)

cdef inline object decode_change_record(bytes stored):
    """Return (group, op, expires_ms, key, value) or ``None`` if malformed."""
    cdef:
        unsigned int klen, vlen
        long long group, expires
        int op
    if (len(stored) < CHANGE_HDR_LEN or
            stored[:4] != CHANGE_RECORD_PREFIX):
        return None
    group = struct.unpack('>Q', stored[4:12])[0]
    op = stored[12]
    expires = struct.unpack('>Q', stored[13:21])[0]
    klen = struct.unpack('>I', stored[21:25])[0]
    vlen = struct.unpack('>I', stored[25:29])[0]
    if len(stored) < CHANGE_HDR_LEN + <Py_ssize_t>klen:
        return None
    if vlen == 0xFFFFFFFF:
        value = None
    else:
        if len(stored) < CHANGE_HDR_LEN + <Py_ssize_t>klen + <Py_ssize_t>vlen:
            return None
        value = stored[CHANGE_HDR_LEN + klen:
                       CHANGE_HDR_LEN + <Py_ssize_t>klen + <Py_ssize_t>vlen]
    key = stored[CHANGE_HDR_LEN:CHANGE_HDR_LEN + <Py_ssize_t>klen]
    return (group, op, expires, key, value)

cdef inline int ensure_bytes(obj) except -1:
    if PyBytes_Check(obj) or obj is None:
        return 1
    raise ValueError('%r is not a bytes object.', obj)

cdef inline _check(int rc):
    """Check the return value of a call to an LSM function."""
    if rc != LSM_OK:
        exc_class = EXC_MAPPING.get(rc, Exception)
        raise exc_class(EXC_MESSAGE_MAPPING.get(rc, 'Unknown error'))

cdef bint IS_PY3K = sys.version_info[0] == 3

cdef inline bytes encode(obj):
    cdef bytes result = None
    if PyUnicode_Check(obj):
        result = PyUnicode_AsUTF8String(obj)
    elif PyBytes_Check(obj):
        result = <bytes>obj
    elif obj is not None:
        result = PyUnicode_AsUTF8String(unicode(obj))
    return result


cdef set OPTIONS = set([])

def option(name, lsm_flag, bool_to_int=False, pre_open=False):
    global OPTIONS
    OPTIONS.add(name)
    def _getter(LSM self):
        cdef int i = -1
        _check(lsm_config(self.db, lsm_flag, &i))
        return i

    def _setter(LSM self, value):
        cdef int i
        if pre_open and self.was_opened:
            raise ValueError('cannot set option after database has been '
                             'opened.')
        if bool_to_int:
            i = value and 1 or 0
        else:
            i = value
        _check(lsm_config(self.db, lsm_flag, &i))
        self._options[name] = value
        return i
    return property(_getter, _setter)


cdef class LSM(object):
    """
    Python wrapper for SQLite4's LSM implementation.

    http://www.sqlite.org/src4/doc/trunk/www/lsmapi.wiki

    Performance notes
    ^^^^^^^^^^^^^^^^^

    Optimizing database write throughput and responsiveness is done by
    configuring and scheduling work and checkpoint operations, and by
    configuring a few other parameters.

    * ``autocheckpoint``, default=2048 in KB, or 2MB

      Controls how often the database is checkpointed. Increasing this value
      to 8MB may improve overall write throughput.

    * ``autoflush``, default=1024 in KB, or 1MB

      Determines how much data, in KB, is allowed to accumulate in the live
      in-memory tree before the tree is marked as "old". The default, 1024K,
      may be increased to improve overall write throughput. Decreasing this
      value reduces memory usage.

    * ``automerge``, default=4 segments

      If auto-work is enabled, then this option is set to the number of
      segments that the library attempts to merge simultaneously. Increasing
      this value may reduce the total amount of data written to the database
      file. Decreasing it has the opposite effect and also decreases the
      average number of segments in the file, which may improve reads.

      The default value is 4, but may be set to any value between 2 and 8.

    * ``autowork``, enabled by default

      Let the database determine when to perform checkpoints, as a part of
      calls to insert(), delete(), or commit(). If set to 0 (false), then
      the application must schedule these operations.

    * ``mmap``, enabled by default on 64-bit systems

      If LSM is running on 64-bit system, mmap may be set to 1 or 0. On
      32-bit systems mmap is always 0.

      If enabled, the entire database file is memory mapped. If false, data
      is accessed using the OS file primitives. Memory mapping can
      significantly improve the performance of read operations, as pages do
      not have to be copied from OS buffers into user space.

    * ``multiple_processes``, enabled by default

      If set to 0 (false) the library does not use file-locking primitives
      to lock the database, which speeds up transactions. This option is
      enabled by default.

    * ``write_safety``, default=1

      This option determines how often the library pauses to wait for data
      written to the file-system to be synced. Since syncing is much slower
      than simply copying data into OS buffers, this option has a large
      effect on write performance. See set_write_safety() for more info.

    * ``transaction_log``, enabled by default

      This option determines whether the db will write changes to a log
      file. If disabled, writes will be faster but there is a chance for
      data loss in the event of application crash or power failure. Option
      is enabled by default.

    The speed of database read operations is largely determined by the number
    of segments in the database file. So optimizing read operations is also
    linked to the configuring and scheduling of database write operations, as
    these policies determine the number of segments that are present in the
    database file at any time.
    """
    cdef:
        lsm_db *db
        bint open_database
        bint was_opened
        bytes encoded_filename
        dict _options
        readonly bint is_open
        readonly int transaction_depth
        readonly filename
        # Frozen "current time" (ms since epoch) for the lifetime of the
        # underlying LSM read transaction. -1 means no read transaction is
        # open yet, so the next read establishes the time.
        long long _read_now_ms
        # The absolute expiration (ms) to apply to records written inside the
        # currently open top-level write transaction, fixed when the first
        # TTL-bearing write is made. 0 means "not fixed yet".
        long long _txn_expires_ms
        # User writes made by the currently open top-level write transaction,
        # as (op, key, expires_ms, value) tuples.  They are turned into feed
        # records immediately before the transaction commits.
        list _pending_changes
        # Length of _pending_changes at each open transaction level, so that
        # rolling back a nested transaction discards exactly its writes.
        list _change_marks
        # Suspends capture while the library itself writes bookkeeping data
        # (vacuum cleanup, subscription acknowledgements, feed records).
        bint _capture_paused
        # Whether committed transactions are appended to the change feed.
        readonly bint change_feed
        # Index into _pending_changes where the current top-level transaction
        # began capturing writes.
        Py_ssize_t _txn_capture_start

    def __cinit__(self):
        self.db = <lsm_db *>0
        self.is_open = False
        self.transaction_depth = 0
        self.was_opened = False
        self._read_now_ms = -1
        self._txn_expires_ms = 0
        self._pending_changes = []
        self._change_marks = []
        self._capture_paused = False
        self.change_feed = True
        self._txn_capture_start = 0

    def __dealloc__(self):
        if self.is_open and self.db:
            lsm_close(self.db)

    def __init__(self, filename, open_database=True, **options):
        """
        :param str filename: Path to database file.
        :param bool open_database: Whether to open the database automatically
            when the class is instantiated.
        :param options: Values for the various tunable options.
        """
        self.filename = filename
        if isinstance(filename, unicode):
            self.encoded_filename = fsencode(filename)
        else:
            self.encoded_filename = encode(filename)

        if 'change_feed' in options:
            self.change_feed = bool(options.pop('change_feed'))
        bad_options = set(options) - OPTIONS
        if bad_options:
            raise ValueError('The following options were not recognized: %s. '
                             'Valid options are:\n%s' %
                             (', '.join(sorted(bad_options)),
                              '\n'.join(sorted(OPTIONS))))
        self._options = options

        self.open_database = open_database
        if self.open_database:
            self.open()

    cpdef open(self):
        """
        Open the database. If the database was already open, this will return
        False, otherwise returns True on success.
        """
        cdef:
            char *filename = self.encoded_filename

        if self.is_open:
            return False

        _check(lsm_new(NULL, &self.db))

        # Configure database handle with any default configuration values.
        for key, value in self._options.items():
            setattr(self, key, value)

        _check(lsm_open(self.db, filename))
        self.is_open = True
        self.was_opened = True
        return True

    cpdef close(self):
        """
        Close the database. If the database was already closed, this will
        return False, otherwise returns True on success.

        .. warning::

            You must close all cursors before attempting to close the db,
            otherwise an ``IOError`` will be raised.
        """
        cdef int rc

        if not self.is_open:
            return False

        rc = lsm_close(self.db)
        if rc in (LSM_BUSY, LSM_MISUSE):
            raise IOError('Unable to close database, one or more '
                          'cursors may still be in use.')
        self.db = <lsm_db *>0
        self.is_open = False
        self._read_now_ms = -1
        _check(rc)
        return True

    page_size = option('page_size', LSM_CONFIG_PAGE_SIZE, pre_open=True)
    """
    Set the page size (in bytes). Default value is 4096 bytes, but may
    be between 256 and 64K.

    .. warning:: This may only be set prior to calling `lsm_open()`.
    """

    block_size = option('block_size', LSM_CONFIG_BLOCK_SIZE, pre_open=True)
    """
    Must be set to a power of two between 64 and 65536, inclusive (block
    sizes between 64KB and 64MB).

    If the connection creates a new database, the block size of the new
    database is set to the value of this option in KB. After lsm_open()
    has been called, querying this parameter returns the actual block
    size of the opened database.

    The default value is 1024 (1MB blocks).

    .. warning:: This may only be set prior to calling `lsm_open()`.
    """

    multiple_processes = option('multiple_processes',
                                LSM_CONFIG_MULTIPLE_PROCESSES, pre_open=True,
                                bool_to_int=True)
    """
    If true, the library uses shared-memory and posix advisory locks to
    co-ordinate access by clients from within multiple processes.
    Otherwise, if false, all database clients must be located in the same
    process.

    The default value is 1, or true.

    .. warning:: This may only be set prior to calling `lsm_open()`.
    """

    readonly = option('readonly', LSM_CONFIG_READONLY, pre_open=True,
                      bool_to_int=True)
    """
    Configure read-only mode for the database.

    .. warning:: This may only be set prior to calling `lsm_open()`.
    """

    write_safety = option('write_safety', LSM_CONFIG_SAFETY)
    """
    From a performance point of view, this option determines how often the
    library pauses to wait for data written to the file-system to be
    stored on the persistent media (e.g. hard disk or solid-state memory).
    This is also known as "syncing" data to disk. Since this is orders of
    magnitude slower than simply copying data into operating system
    buffers, the value of this option has a large effect on write
    performance.

    If LSM_CONFIG_SAFETY is set to 2 (FULL), then the library syncs the
    data written to the log file to disk whenever a transaction is
    committed. Or, if LSM_CONFIG_SAFETY is set to 1 (NORMAL), then data
    is only synced to disk when a checkpoint is performed. Finally, if it
    is set to 0 (OFF), then no data is ever synced to disk.

    The default value is 1 (NORMAL).

    * 0 (off):    No robustness. A system crash may corrupt the database.

    * 1 (normal): Some robustness. A system crash may not corrupt the
                  database file, but recently committed transactions may
                  be lost following recovery.

    * 2 (full):   Full robustness. A system crash may not corrupt the
                  database file. Following recovery the database file
                  contains all successfully committed transactions.
    """

    autoflush = option('autoflush', LSM_CONFIG_AUTOFLUSH)
    """
    This value determines the amount of data allowed to accumulate in a
    live in-memory tree before it is marked as old. After committing a
    transaction, a connection checks if the size of the live in-memory
    tree, including data structure overhead, is greater than the value of
    this option in KB. If it is, and there is not already an old in-memory
    tree, the live in-memory tree is marked as old.

    An old in-memory tree is immutable - new data is always inserted into
    the live tree. There may be at most one old tree in memory at a time.

    The maximum allowable value is 1048576 (1GB). There is no minimum
    value. If this parameter is set to zero, then an attempt is made to
    mark the live in-memory tree as old after each transaction is
    committed.

    The default value is 1024 (1MB).
    """

    autowork = option('autowork', LSM_CONFIG_AUTOWORK, bool_to_int=True)
    """
    If auto-work is enabled, then this option is set to the number of
    segments that the library attempts to merge simultaneously. Increasing
    this value may reduce the total amount of data written to the database
    file. Decreasing it increases the amount of data written to the file,
    but also decreases the average number of segments present in the file,
    which can improve the performance of database read operations.

    Additionally, whether or not auto-work is enabled, this option is used
    to determine the maximum number of segments of a given age that are
    allowed to accumulate in the database file.

    May be set to 1 or 0, the default being 1.
    """

    automerge = option('automerge', LSM_CONFIG_AUTOMERGE)
    """
    If auto-work is enabled, then this option is set to the number of
    segments that the library attempts to merge simultaneously. Increasing
    this value may reduce the total amount of data written to the database
    file. Decreasing it increases the amount of data written to the file,
    but also decreases the average number of segments present in the file,
    which can improve the performance of database read operations.

    Additionally, whether or not auto-work is enabled, this option is used
    to determine the maximum number of segments of a given age that are
    allowed to accumulate in the database file. This is described in the
    compulsary work and checkpoints section below.

    The default value is 4. This option must be set to a value between
    2 and 8, inclusive.
    """

    autocheckpoint = option('autocheckpoint', LSM_CONFIG_AUTOCHECKPOINT)
    """
    If this option is set to non-zero value N, then a checkpoint is
    automatically attempted after each N KB of data have been written to
    the database file.

    The amount of uncheckpointed data already written to the database file
    is a global parameter. After performing database work (writing to the
    database file), the process checks if the total amount of
    uncheckpointed data exceeds the value of this paramter. If so, a
    checkpoint is performed. This means that this option may cause the
    connection to perform a checkpoint even if the current connection has
    itself written very little data into the database file.

    The default value is 2048 (checkpoint every 2MB).
    """

    mmap = option('mmap', LSM_CONFIG_MMAP)
    """
    If LSM is running on a system with a 64-bit address space, this option
    may be set to either 1 (true) or 0 (false). On a 32-bit platform, it
    is always set to 0.

    If it is set to true, the entire database file is memory mapped. Or,
    if it is false, data is accessed using ordinary OS file read and write
    primitives. Memory mapping the database file can significantly improve
    the performance of read operations, as database pages do not have to
    be copied from operating system buffers into user space buffers before
    they can be examined.

    This option may not be set if there is a read or write transaction
    open on the database.
    """

    transaction_log = option('transaction_log', LSM_CONFIG_USE_LOG,
                             bool_to_int=True)
    """
    This is another option that may be set to either 1 (true) or 0 (false).
    The default value is 1 (true). If it is set to false, then the library
    does not write data into the database log file. This makes writing
    faster, but also means that if an application crash or power failure
    occurs, it is very likely that any recently committed transactions
    will be lost.

    If this option is set to true, then an application crash cannot cause
    data loss. Whether or not data loss may occur in the event of a power
    failure depends on the value of the LSM_CONFIG_SAFETY parameter.

    This option can only be set if the connection does not currently have
    an open write transaction.
    """

    cpdef int pages_written(self):
        """
        The number of 4KB pages written to the database file during the
        lifetime of this connection.
        """
        cdef int npages
        _check(lsm_info(self.db, LSM_INFO_NWRITE, &npages))
        return npages

    cpdef int pages_read(self):
        """
        The number of 4KB pages read from the database file during the
        lifetime of this connection.
        """
        cdef int npages
        _check(lsm_info(self.db, LSM_INFO_NREAD, &npages))
        return npages

    cpdef int checkpoint_size(self):
        """
        The number of KB written to the database file since the most recent
        checkpoint.
        """
        cdef int nkb
        _check(lsm_info(self.db, LSM_INFO_CHECKPOINT_SIZE, &nkb))
        return nkb

    cpdef tuple tree_size(self):
        """
        At any time, there are either one or two tree structures held in shared
        memory that new database clients will access (there may also be
        additional tree structures being used by older clients - this API does
        not provide information on them). One tree structure - the current
        tree - is used to accumulate new data written to the database. The
        other tree structure - the old tree - is a read-only tree holding
        older data and may be flushed to disk at any time.

        Assuming no error occurs, the location pointed to by the first of the
        two (int *) arguments is set to the size of the old in-memory tree in
        KB. The second is set to the size of the current, or live in-memory
        tree.
        """
        cdef int t1, t2
        _check(lsm_info(self.db, LSM_INFO_TREE_SIZE, &t1, &t2))
        return (t1, t2)

    def __enter__(self):
        """
        Use the database as a context manager. The database will be closed
        when the wrapped block exits.
        """
        self.open()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    # ------------------------------------------------------------------
    # Expiration (TTL) support helpers
    # ------------------------------------------------------------------
    cdef inline long long _read_time(self):
        """Return the time (ms) that reads in the current read transaction
        must use, lazily freezing the wall clock on first use. The underlying
        LSM engine opens a read transaction whenever a cursor (or write
        transaction) is opened and closes it once the last of those is closed,
        so the frozen time tracks exactly the MVCC snapshot's lifetime."""
        if self._read_now_ms < 0:
            self._read_now_ms = _now_ms()
        return self._read_now_ms

    cdef inline void _release_read(self):
        """Forget the frozen read time. Invoked once the engine has closed the
        read transaction (the last cursor was closed and no write transaction
        is open), so the next read establishes a fresh snapshot and time."""
        if self.transaction_depth == 0:
            self._read_now_ms = -1

    cdef inline long long _resolve_expires(self, long long ttl_ms):
        """Resolve a TTL duration (ms) into an absolute expiration time.

        A non-positive duration means "never expire" and yields 0. Within an
        open top-level write transaction the absolute time is computed once
        (the first TTL write fixes the transaction's commit time) and reused
        for every subsequent write, so all records of one transaction share
        the same expiration base."""
        if ttl_ms <= 0:
            return 0
        if self.transaction_depth > 0:
            if self._txn_expires_ms == 0:
                self._txn_expires_ms = _now_ms() + ttl_ms
            return self._txn_expires_ms
        return _now_ms() + ttl_ms

    cdef inline void _reset_write_ttl(self):
        self._txn_expires_ms = 0

    cdef inline void _reset_txn_capture(self):
        """Discard all pending change capture for the current top-level
        transaction. Used whenever a write transaction is abandoned (BUSY
        retry, error, or rollback) so no partial batch can leak into the
        feed."""
        self._pending_changes = []
        self._change_marks = []
        self._txn_capture_start = 0

    # ------------------------------------------------------------------
    # Change-feed capture helpers
    # ------------------------------------------------------------------
    cdef inline void _record_change(self, int op, bytes key,
                                    long long expires_ms, object value):
        """Remember one user write of the open top-level transaction. The
        recorded value is the user value, never its TTL envelope, so the feed
        reports exactly what the application committed."""
        if self.change_feed and not self._capture_paused:
            self._pending_changes.append((op, key, expires_ms, value))

    cdef long long _next_change_seq(self) except -1:
        """Return the first unused change sequence number.

        Must be called while holding the writer lock (i.e. inside a write
        transaction). The largest existing sequence number is read from the
        ordered store; a single seek finds it. Because only one writer may be
        active at a time, allocating ``max+1`` yields globally increasing
        numbers that follow commit order."""
        cdef:
            lsm_cursor *pcursor = <lsm_cursor *>0
            bytes boundary = _prefix_end(CHANGE_MAGIC)
            char *bbuf
            char *kbuf
            Py_ssize_t blen
            int klen
            int rc
            long long seq = 1

        PyBytes_AsStringAndSize(boundary, &bbuf, &blen)
        lsm_csr_open(self.db, &pcursor)
        try:
            rc = lsm_csr_seek(pcursor, <void *>bbuf, blen, LSM_SEEK_LE)
            if rc == LSM_OK and lsm_csr_valid(pcursor):
                lsm_csr_key(pcursor, <const void **>(&kbuf), &klen)
                if klen == CHANGE_KEY_LEN and \
                        kbuf[:CHANGE_MAGIC_LEN] == CHANGE_MAGIC:
                    seq = struct.unpack(
                        '>Q', kbuf[CHANGE_MAGIC_LEN:CHANGE_KEY_LEN])[0] + 1
        finally:
            lsm_csr_close(pcursor)
            lsm_csr_drain_cache(self.db)
        return seq

    cdef void _publish_changes(self) except *:
        """Write the pending user writes as feed records.

        Called with the top-level write transaction still open, immediately
        before it commits, so the feed records become durable atomically with
        the data they describe. Capture is suspended so the bookkeeping
        records themselves never appear in the feed."""
        cdef:
            list changes = self._pending_changes
            Py_ssize_t start = self._txn_capture_start
            Py_ssize_t i
            long long seq
            long long group
            int op
            bytes key
            bytes value
            bytes record
            bytes fkey
            long long expires_ms

        if start >= len(changes):
            return

        seq = self._next_change_seq()
        group = seq
        self._capture_paused = True
        try:
            for i in range(start, len(changes)):
                op, key, expires_ms, value = changes[i]
                record = encode_change_record(
                    group, op, expires_ms, key, value)
                fkey = feed_key(seq)
                _check(lsm_insert(
                    self.db, <char *>fkey, CHANGE_KEY_LEN,
                    <char *>record, len(record)))
                seq += 1
        finally:
            self._capture_paused = False

    cpdef insert(self, key, value, ttl_ms=0):
        """
        Insert a key/value pair to the database. If the key exists, the
        previous value will be overwritten.

        :param ttl_ms: Optional time-to-live in milliseconds. When greater
            than zero, the value is stamped with an absolute expiration time
            measured from the moment the writing transaction commits. A
            value whose expiration time has passed by the start of a read
            transaction is treated as if it did not exist. Overwriting a key
            (including an expired one) stores a brand new value with its own
            expiration; the previous record's deadline can never cause the
            new value to disappear early. A ``ttl_ms`` of zero (the default)
            stores a value that never expires.

        .. note::

            Rather than calling :py:meth:`~LSM.insert`, you can simply treat
            your database as a dictionary and use the
            :py:meth:`~LSM.__setitem__` API:

            .. code-block:: python

                # These are equivalent:
                lsm_db.insert('key', 'value')
                lsm_db['key'] = 'value'
        """
        cdef:
            bytes bkey = encode(key)
            bytes bvalue = encode(value)
            bytes stored
            char *kbuf
            char *vbuf
            int rc
            int attempts = 0
            long long expires_ms
            Py_ssize_t klen, vlen
            bint auto_commit = (self.transaction_depth == 0)

        if ttl_ms < 0:
            raise ValueError('ttl_ms must be non-negative.')
        if is_internal_key(bkey):
            raise KeyError('Cannot write to a reserved internal key.')

        PyBytes_AsStringAndSize(bkey, &kbuf, &klen)

        if not auto_commit:
            # Inside an explicit transaction the expiration base is fixed once
            # per top-level transaction; no retry is appropriate because the
            # caller owns the transaction boundaries.
            expires_ms = self._resolve_expires(ttl_ms)
            stored = ttl_wrap(bvalue, expires_ms) if expires_ms else bvalue
            PyBytes_AsStringAndSize(stored, &vbuf, &vlen)
            _check(lsm_insert(self.db, kbuf, klen, vbuf, vlen))
            self._record_change(CHANGE_OP_PUT, bkey, expires_ms, bvalue)
            return

        # A standalone write runs in its own top-level transaction. Retry the
        # whole atomic transaction if another process momentarily owns the
        # writer lock (BUSY). Each attempt re-resolves the expiration so the
        # deadline is always measured from the actual commit instant.
        while True:
            attempts += 1
            expires_ms = self._resolve_expires(ttl_ms)
            stored = ttl_wrap(bvalue, expires_ms) if expires_ms else bvalue
            PyBytes_AsStringAndSize(stored, &vbuf, &vlen)
            try:
                self.begin()
                rc = lsm_insert(self.db, kbuf, klen, vbuf, vlen)
                if rc != LSM_OK:
                    self.rollback(False)
                    self._reset_write_ttl()
                    self._reset_txn_capture()
                    if rc == LSM_BUSY and attempts < 100000:
                        time.sleep(0.005)
                        continue
                    _check(rc)
                self._record_change(CHANGE_OP_PUT, bkey, expires_ms, bvalue)
                self.commit()
                return
            except IOError:
                # begin()/commit() reported BUSY. Make sure no half-open
                # transaction survives, then retry.
                if self.transaction_depth > 0:
                    self.rollback(False)
                self._reset_write_ttl()
                self._reset_txn_capture()
                if attempts >= 100000:
                    raise
                time.sleep(0.005)

    cpdef update(self, dict values, ttl_ms=0):
        """
        Add an arbitrary number of key/value pairs. Unlike the Python
        ``dict.update`` method, :py:meth:`~LSM.update` does not accept
        arbitrary keyword arguments and only takes a single dictionary as
        the parameter.

        :param dict values: Key/value pairs to write.
        :param ttl_ms: Optional time-to-live in milliseconds applied to every
            value in ``values``. See :py:meth:`~LSM.insert` for the semantics.
        """
        for key in values:
            self.insert(key, values[key], ttl_ms)

    cpdef fetch(self, key, int seek_method=LSM_SEEK_EQ):
        """
        Retrieve a value from the database.

        :param str key: The key to retrieve.
        :param int seek_method: Instruct the database how to match the key.
        :raises: ``KeyError`` if a matching key cannot be found. See below
            for more details.

        The following seek methods can be specified.

        * ``SEEK_EQ`` (default): match key based on equality. If no match is
            found, then a ``KeyError`` is raised.
        * ``SEEK_LE``: if the key does not exist, return the largest key in the
            database that is *smaller* than the given key. If no smaller key
            exists, then a ``KeyError`` will be raised.
        * ``SEEK_GE``: if the key does not exist, return the smallest key in
            the database that is *larger* than the given key. If no larger key
            exists, then a ``KeyError`` will be raised.

        .. note::

            Instead of calling :py:meth:`fetch`, you can simply treat your
            database like a dictionary.

            Example:

            .. code-block:: python

                # These are equivalent:
                val = lsm_db.fetch('key')
                val = lsm_db['key']

                # You can specify the `seek_method` by passing a tuple:
                val = lsm_db.fetch('other-key', SEEK_LE)
                val = lsm_db['other-key', SEEK_LE]
        """
        cdef:
            lsm_cursor *pcursor = <lsm_cursor *>0
            bytes bkey = encode(key)
            char *kbuf
            char *vbuf
            int rc
            int vlen
            Py_ssize_t klen
            long long now_ms
            bytes stored

        PyBytes_AsStringAndSize(bkey, &kbuf, &klen)

        # Freeze the read time for this read transaction. All expiration
        # decisions below use it, so the result cannot change as wall-clock
        # time advances (the underlying snapshot already protects against
        # commits by other processes).
        now_ms = self._read_time()

        # Bookkeeping keys (change feed, subscription state) are not user
        # data: they must not be readable, nor allowed to satisfy a SEEK_LE/
        # SEEK_GE lookup for a nearby user key.
        if is_internal_key(bkey):
            raise KeyError(key)

        # Use low-level cursor APIs for performance, since this method could
        # be a hot-spot. Another idea is to use a cursor cache or a shared
        # cursor context. Or the method could accept a cursor as a parameter.
        lsm_csr_open(self.db, &pcursor)
        try:
            rc = lsm_csr_seek(pcursor, <void *>kbuf, klen, seek_method)
            if rc != LSM_OK or not lsm_csr_valid(pcursor):
                raise KeyError(key)

            if seek_method == LSM_SEEK_EQ:
                rc = lsm_csr_value(pcursor, <const void **>(&vbuf), &vlen)
                if rc != LSM_OK:
                    raise KeyError(key)
                stored = vbuf[:vlen]
                if not ttl_record_live(stored, now_ms):
                    raise KeyError(key)
                return ttl_unwrap(stored)

            # For SEEK_LE / SEEK_GE, skip past any expired or bookkeeping
            # records in the direction of the seek.
            while lsm_csr_valid(pcursor):
                if is_internal_key(_cursor_raw_key(pcursor)):
                    if seek_method == LSM_SEEK_LE:
                        rc = lsm_csr_prev(pcursor)
                    else:
                        rc = lsm_csr_next(pcursor)
                    if rc != LSM_OK:
                        break
                    continue
                rc = lsm_csr_value(pcursor, <const void **>(&vbuf), &vlen)
                if rc != LSM_OK:
                    raise KeyError(key)
                stored = vbuf[:vlen]
                if ttl_record_live(stored, now_ms):
                    return ttl_unwrap(stored)
                if seek_method == LSM_SEEK_LE:
                    rc = lsm_csr_prev(pcursor)
                else:
                    rc = lsm_csr_next(pcursor)
                if rc != LSM_OK:
                    break
            raise KeyError(key)
        finally:
            lsm_csr_close(pcursor)
            self._release_read()

    cpdef fetch_bulk(self, keys, int seek_method=LSM_SEEK_EQ):
        """
        Retrieve multiple values from the database.

        :param list keys: Keys to retrieve.
        :param int seek_method: Instruct the database how to match the key.
        :return: dictionary mapping key to value.
        """
        cdef:
            lsm_cursor *pcursor = <lsm_cursor *>0
            bytes bkey
            char *kbuf
            char *vbuf
            dict accum = {}
            int rc
            int vlen
            Py_ssize_t klen
            long long now_ms
            bytes stored

        now_ms = self._read_time()
        lsm_csr_open(self.db, &pcursor)

        try:
            for key in keys:
                bkey = encode(key)
                if is_internal_key(bkey):
                    continue
                PyBytes_AsStringAndSize(bkey, &kbuf, &klen)

                rc = lsm_csr_seek(pcursor, <void *>kbuf, klen, seek_method)
                if rc == LSM_OK and lsm_csr_valid(pcursor):
                    if is_internal_key(_cursor_raw_key(pcursor)):
                        continue
                    rc = lsm_csr_value(pcursor, <const void **>(&vbuf), &vlen)
                    if rc == LSM_OK:
                        stored = vbuf[:vlen]
                        if ttl_record_live(stored, now_ms):
                            accum[key] = ttl_unwrap(stored)
        finally:
            lsm_csr_close(pcursor)
            self._release_read()

        return accum

    def fetch_range(self, start, end, reverse=False):
        """
        Fetch a range of keys, inclusive of both the start and end keys. If
        the start key is not specified, then the first key in the database will
        be used. If the end key is not specified, then all succeeding keys will
        be fetched.

        If the start key is less than the end key, then the keys will be
        returned in ascending order. The logic for selecting the first and last
        key in the event either key is missing is such that:

        * The start key will be the smallest key in the database that is
          larger than the given key (same as ``SEEK_GE``).
        * The end key will be the largest key in the database that is smaller
          than the given key (same as ``SEEK_LE``).

        If the start key is greater than the end key, then the keys will be
        returned in descending order. The logic for selecting the first and
        last key in the event either key is missing is such that:

        * The start key will be the largest key in the database that is
          smaller than the given key (same as ``SEEK_LE``).
        * The end key will be the smallest key in the database that is larger
          than the given key (same as ``SEEK_GE``).

        .. note::

            If one or both keys is ``None`` and you wish to fetch in reverse,
            you need to specify a third parameter, ``reverse=True``.

        .. note::

            Rather than using :py:meth:`~LSM.fetch_range`, you can use
            the :py:meth:`~LSM.__setitem__` API and pass in a slice. The
            examples below will use the slice API.

        Say we have the following data:

        .. code-block:: python

            db.update({
              'a': 'A',
              'c': 'C',
              'd': 'D',
              'f': 'F',
            })

        Here are some example calls using ascending order:

        .. code-block:: pycon

            >>> db['a':'d']
            [('a', 'A'), ('c', 'C'), ('d', 'D')]

            >>> db['a':'e']
            [('a', 'A'), ('c', 'C'), ('d', 'D')]

            >>> db['b':'e']
            [('c', 'C'), ('d', 'D')]

        If one of the boundaries is not specified (``None``), then it will
        start at the lowest or highest key, respectively.

        .. code-block:: pycon

            >>> db[:'ccc']
            [('a', 'A'), ('c', 'C')]

            >>> db['ccc':]
            [('d', 'D'), ('f', 'F')]

            >>> db[:'x']
            [('a', 'A'), ('c', 'C'), ('d', 'D'), ('f', 'F')]

        If the start key is higher than the highest key, no results are
        returned.

        .. code-block:: pycon

            >>> db['x':]
            []

        If the end key is lower than the lowest key, no results are returned.

        .. code-block:: pycon

            >>> db[:'0']
            []

        .. note::

            If the start key is greater than the end key, lsm-python will
            assume you want the range in reverse order.

        Examples in descending (reverse) order:

        .. code-block:: pycon

            >>> db['d':'a']
            [('d', 'D'), ('c', 'C'), ('a', 'A')]

            >>> db['e':'a']
            [('d', 'D'), ('c', 'C'), ('a', 'A')]

            >>> db['e':'b']
            [('d', 'D'), ('c', 'C')]

        If one of the boundaries is not specified (``None``), then it will
        start at the highest and lowest keys, respectively.

        .. code-block:: pycon

            >>> db['ccc'::True]
            [('c', 'C'), ('a', 'A')]

            >>> db[:'ccc':True]
            [('f', 'F'), ('d', 'D')]

            >>> db['x'::True]
            [('f', 'F'), ('d', 'D'), ('c', 'C'), ('a', 'A')]

        If the end key is higher than the highest key, no results are
        returned.

        .. code-block:: pycon

            >>> db[:'x':True]
            []

        If the start key is lower than the lowest key, no results are
        returned.

        .. code-block:: pycon

            >>> db['0'::True]
            []
        """
        cdef:
            bint first = start is None
            bint last = end is None
            bint one_empty = (first and not last) or (last and not first)
            bint none_empty = not first and not last

        if reverse:
            if one_empty:
                start, end = end, start
            if none_empty and (start < end):
                start, end = end, start

        if none_empty and start > end:
            reverse = True

        try:
            if reverse:
                cursor = self.cursor(reverse=True)
            else:
                cursor = self.cursor()

            for item in cursor.fetch_range(start, end):
                yield item
        finally:
            cursor.close()

    cpdef delete(self, key):
        """
        Remove the specified key and value from the database. If the key does
        not exist, no exception is raised.

        .. note::

            You can delete keys using Python's dictionary API:

            .. code-block:: python

                # These are equivalent:
                lsm_db.delete('some-key')
                del lsm_db['some-key']
        """
        cdef:
            bytes bkey = encode(key)
            char *kbuf
            Py_ssize_t klen
            int rc
            int attempts = 0
            bint auto_commit = (self.transaction_depth == 0)

        if is_internal_key(bkey):
            raise KeyError('Cannot delete a reserved internal key.')
        PyBytes_AsStringAndSize(bkey, &kbuf, &klen)
        if not auto_commit:
            _check(lsm_delete(self.db, kbuf, klen))
            self._record_change(CHANGE_OP_DELETE, bkey, 0, None)
            return

        # Standalone delete: wrap in a retried transaction so a transient
        # writer lock (BUSY) in another process does not fail the call.
        while True:
            attempts += 1
            try:
                self.begin()
                rc = lsm_delete(self.db, kbuf, klen)
                if rc != LSM_OK:
                    self.rollback(False)
                    self._reset_txn_capture()
                    if rc == LSM_BUSY and attempts < 100000:
                        time.sleep(0.005)
                        continue
                    _check(rc)
                self._record_change(CHANGE_OP_DELETE, bkey, 0, None)
                self.commit()
                return
            except IOError:
                if self.transaction_depth > 0:
                    self.rollback(False)
                self._reset_txn_capture()
                if attempts >= 100000:
                    raise
                time.sleep(0.005)

    cpdef delete_range(self, start, end):
        """
        Delete a range of keys, though the start and end keys themselves
        are not deleted.

        :param str start: Beginning of range. This key is **not** removed.
        :param str end: End of range. This key is **not** removed.

        Rather than using :py:meth:`~LSM.delete_range`, you can use Python's
        ``del`` keyword, specifying a slice of keys.

        Example:

        .. code-block:: pycon

            >>> for key in 'abcdef':
            ...     db[key] = key.upper()

            >>> del db['a':'c']  # This will only delete 'b'.
            >>> 'a' in db, 'b' in db, 'c' in db
            (True, False, True)

            >>> del db['0':'d']
            >>> print list(db)
            [('d', 'D'), ('e', 'E'), ('f', 'F')]
        """
        cdef:
            bytes bstart = encode(start)
            bytes bend = encode(end)
            char *sb
            char *eb
            Py_ssize_t sblen, eblen
            int rc
            int attempts = 0
            bint auto_commit = (self.transaction_depth == 0)

        PyBytes_AsStringAndSize(bstart, &sb, &sblen)
        PyBytes_AsStringAndSize(bend, &eb, &eblen)

        if _range_hits_internal(bstart, bend):
            raise KeyError('Cannot delete a range covering reserved keys.')
        if not auto_commit:
            _check(lsm_delete_range(self.db, sb, sblen, eb, eblen))
            self._record_change(CHANGE_OP_DELETE_RANGE, bstart, 0, bend)
            return

        if _range_hits_internal(bstart, bend):
            raise KeyError('Cannot delete a range covering reserved keys.')
        # Standalone range delete: retry on a transient writer lock (BUSY).
        while True:
            attempts += 1
            rc = lsm_delete_range(self.db, sb, sblen, eb, eblen)
            if rc == LSM_BUSY and attempts < 100000:
                time.sleep(0.005)
                continue
            _check(rc)
            self._record_change(CHANGE_OP_DELETE_RANGE, bstart, 0, bend)
            return

    def __getitem__(self, key):
        """
        Dictionary API wrapper for the :py:meth:`fetch` and
        :py:meth:`fetch_range` methods.

        :param key: Either a string or a slice. Additionally, a second
            parameter can be supplied indicating what seek method to use.

        Examples using single keys:

        * ``['charlie']``, search for the key *charlie*.
        * ``['2014.XXX', SEEK_LE]``, return the key whose value is
          equal to *2014.XXX*. If no such key exists, return the lowest
          key that **does not exceed** *2014.XXX*. If there is no lower key,
          then a ``KeyError`` will be raised.
        * ``['2014.XXX', SEEK_GE]``, return the key whose value is
          equal to *2014.XXX*. If no such key exists, return the greatest
          key that **does not precede** *2014.XXX*. If there is no higher key,
          then a ``KeyError`` will be raised.

        Examples using slices (SEEK_LE and SEEK_GE cannot be used with slices):

        * ``['a':'z']``, return all keys from *a* to *z* in ascending order.
        * ``['z':'a']``, return all keys from *z* to *a* in reverse order.
        * ``['a':]``, return all key/value pairs from ``a`` on up.
        * ``[:'z']``, return all key/value pairs up to and including ``z``.
        * ``['a'::True]``, return all key/value pairs from ``a`` on up in
          reverse order.

        .. note::

            When fetching slices, a ``KeyError`` will not be raised under
            any circumstances.
        """
        cdef int seek_method = LSM_SEEK_EQ
        cdef bint reverse

        if isinstance(key, slice):
            return self.fetch_range(key.start, key.stop, key.step)
        else:
            if isinstance(key, tuple):
                key, seek_method = key
            return self.fetch(key, seek_method)

    def __setitem__(self, key, value):
        """
        Dictionary API wrapper for the :py:meth:`insert` method.

        To attach a time-to-live through the dictionary API, assign a
        ``(value, ttl_ms)`` tuple:

        .. code-block:: python

            db['temp'] = ('payload', 5000)   # expires 5 seconds after commit.
            db['perm'] = 'payload'           # never expires.
        """
        if isinstance(value, tuple) and len(value) == 2:
            self.insert(key, value[0], value[1])
        else:
            self.insert(key, value)

    def __delitem__(self, key):
        """
        Dictionary API wrapper for the :py:meth:`delete` and
        :py:meth:`delete_range` methods.

        :param key: Either a string or a slice. Additionally, a second
            parameter can be supplied indicating what seek method to use.

        .. note::

            When deleting a range of keys, the start and end keys themselves
            are **not** deleted, only the intervening keys.
        """
        if isinstance(key, slice):
            self.delete_range(key.start, key.stop)
        else:
            self.delete(key)

    def __contains__(self, key):
        """
        Return a boolean indicating whether the given key exists.
        """
        try:
            self.fetch(key)
        except KeyError:
            return False
        else:
            return True

    def __iter__(self):
        """
        Efficiently iterate through the items in the database. This method
        yields successive key/value pairs.

        .. note::

            The return value is a generator.
        """
        with self.cursor() as cursor:
            for item in cursor:
                yield item

    def __reversed__(self):
        """
        Efficiently iterate through the items in the database in reverse
        order. This method yields successive key/value pairs.
        """
        with self.cursor(True) as cursor:
            for item in cursor:
                yield item

    def keys(self, reverse=False):
        """
        Return a generator that successively yields the keys in the database.

        :param bool reverse: Return the keys in reverse order.
        :rtype: generator
        """
        with self.cursor(reverse) as cursor:
            for key in cursor.keys():
                yield key

    def values(self, reverse=False):
        """
        Return a generator that successively yields the values in the database.
        The values are **ordered based on their key**.

        :param bool reverse: Return the values in reverse key-order.
        :rtype: generator
        """
        with self.cursor(reverse) as cursor:
            for value in cursor.values():
                yield value

    cpdef int incr(self, key):
        cdef bytes value
        cdef int ivalue
        try:
            value = self[key]
        except KeyError:
            ivalue = 0
        else:
            ivalue = struct.unpack('>q', value)[0]
        ivalue += 1
        self[key] = struct.pack('>q', ivalue)
        return ivalue

    cpdef flush(self):
        """
        Flush the in-memory tree to disk, creating a new segment.

        The contents of an old in-memory tree may be written into the database
        file at any point. Once its contents have been written (or "flushed")
        to the database file, the in-memory tree may be discarded. Flushing an
        in-memory tree to the database file creates a new database "segment".
        A database segment is an immutable b-tree structure stored within the
        database file. A single database file may contain up to 64 segments.

        At any point, two or more existing segments within the database file
        may be merged together into a single segment. Once their contents has
        been merged into the new segment, the original segments may be
        discarded.

        After the set of segments in a database file has been modified (either
        by flushing an in-memory tree to disk or by merging existing segments
        together), the changes may be made persistent by "checkpointing" the
        database. Checkpointing involves updating the database file header and
        (usually) syncing the contents of the database file to disk.
        """
        _check(lsm_flush(self.db))

    cpdef int work(self, int nmerge=1, int nkb=4096) except -1:
        """
        Explicitly perform work on the database structure.

        If the database has an old in-memory tree when :py:meth:`work` is
        called, it is flushed to disk. If this means that more than ``nkb`` of
        data is written to the database file, no further work is performed.
        Otherwise, the number of KB written is subtracted from nKB before
        proceeding.

        Typically you will use ``1`` for the parameter in order to *optimize*
        the database.

        :param int nkb: Limit on the number of KB of data that should be
            written to the database file before the call returns. It is a
            hint and is not honored strictly.
        :returns: The number of KB written to the database file.

        .. note::

            A background thread or process is ideal for running this method.
        """
        cdef int nbytes_written
        cdef int rc
        rc = lsm_work(self.db, nmerge, nkb, &nbytes_written)
        if rc == LSM_BUSY:
            raise RuntimeError('Unable to acquire the worker lock. Perhaps '
                               'another thread or process is working on the '
                               'database?')
        _check(rc)
        return nbytes_written

    cpdef int checkpoint(self, int nkb) except -1:
        """
        Write to the database file header. If the current snapshot has already
        been checkpointed, calling this function is a no-op. In this case if
        pnKB is not NULL, *nkb is set to 0. Or, if the current snapshot is
        successfully checkpointed by this function and pbKB is not NULL, *nkb
        is set to the number of bytes written to the database file since the
        previous checkpoint (the same measure as returned by the
        LSM_INFO_CHECKPOINT_SIZE query).
        """
        _check(lsm_checkpoint(self.db, &nkb))
        return nkb

    cpdef int work_until_idle(self, int nmerge=1, int nkb=131072,
                              int max_calls=20000) except -1:
        """Repeatedly run :py:meth:`work` until the engine reports no further
        merges or block moves are possible, or until ``max_calls`` invocations
        have been made. BUSY results (another process transiently holding the
        worker lock) are retried rather than raised. Returns the cumulative
        number of KB written. Used internally by :py:meth:`vacuum`."""
        cdef:
            int total = 0
            int written
            int guard = 0
            int busy_streak = 0
        # A hard cap protects against a livelock when another process keeps
        # appending fresh segments faster than they can all be merged.
        while guard < max_calls:
            written = self._work_retry(nmerge, nkb)
            guard += 1
            if written == 0:
                busy_streak += 1
                # A few consecutive no-op calls indicate the structure has
                # settled for the snapshot we are allowed to compact.
                if busy_streak >= 8:
                    break
                time.sleep(0.005)
            else:
                busy_streak = 0
                total += written
        return total

    cdef inline int _work_retry(self, int nmerge, int nkb) except -1:
        """Run lsm_work, transparently retrying while another process holds
        the worker lock. LSM_MISUSE indicates a cursor is still registered on
        this handle (so work cannot run) and is treated as a no-op."""
        cdef:
            int nbytes_written
            int rc
            int attempts = 0
        while True:
            rc = lsm_work(self.db, nmerge, nkb, &nbytes_written)
            if rc == LSM_MISUSE:
                return 0
            if rc != LSM_BUSY:
                break
            attempts += 1
            if attempts >= 100000:
                _check(rc)
            time.sleep(0.005)
        _check(rc)
        return nbytes_written

    cdef inline void _flush_retry(self) except *:
        """Flush the in-memory tree, retrying while another process holds the
        worker lock. LSM_MISUSE means there is currently no flushable tree (or
        a cached cursor remains on the handle), in which case flushing is a
        no-op."""
        cdef:
            int rc
            int attempts = 0
        while True:
            rc = lsm_flush(self.db)
            if rc == LSM_MISUSE:
                return
            if rc != LSM_BUSY:
                break
            attempts += 1
            if attempts >= 100000:
                _check(rc)
            time.sleep(0.005)
        _check(rc)

    cdef inline int _checkpoint_retry(self, int nkb) except -1:
        """Checkpoint, retrying while another process holds the checkpointer
        or worker lock."""
        cdef:
            int rc
            int attempts = 0
        while True:
            rc = lsm_checkpoint(self.db, &nkb)
            if rc != LSM_BUSY:
                break
            attempts += 1
            if attempts >= 100000:
                _check(rc)
            time.sleep(0.005)
        _check(rc)
        return nkb

    cpdef vacuum(self, int batch_size=128):
        """
        Reclaim space occupied by expired values and obsolete record versions.

        This is the operational maintenance entry point. It:

        1. Opens a stable read snapshot and enumerates every record whose
           expiration time has passed, deleting them in small committed
           batches. Because each batch is a normal transaction, concurrent
           writers in other processes keep committing; if a writer commits a
           newer version of a key the batch also touches, the batch is retried
           against the newer snapshot rather than overwriting it.
        2. Flushes the in-memory tree, merges all segments into a single
           segment so live data is packed into the lowest database blocks, and
           checkpoints the result.
        3. Truncates the database file to drop trailing free blocks, returning
           the physical space to the file system even while other connections
           remain open.

        :param int batch_size: Maximum number of expired keys removed per
            transaction. Smaller values reduce the window in which a concurrent
            writer can cause a retry.
        :returns: The number of expired records deleted.
        """
        cdef:
            long long now_ms
            list batch
            bytes raw_key
            int removed = 0
            int attempts = 0
            int scans = 0
            lsm_cursor *pcursor = <lsm_cursor *>0
            char *kbuf
            char *vbuf
            int rc
            int vlen
            int klen

        if batch_size <= 0:
            raise ValueError('batch_size must be a positive integer.')

        # ---- Phase 1: delete expired records in bounded transactions ----
        # Each iteration freshly scans the newest snapshot. If a concurrent
        # writer commits while a batch is being applied (BUSY), the batch is
        # discarded and re-scanned rather than retried blindly, so maintenance
        # always makes progress against the current snapshot instead of
        # spinning on keys another process keeps changing.
        while scans < 1000000:
            scans += 1
            batch = []
            now_ms = self._read_time()
            # Use a raw low-level cursor so that already-expired records (which
            # the TTL-aware Cursor hides) remain visible for collection.
            lsm_csr_open(self.db, &pcursor)
            try:
                rc = lsm_csr_first(pcursor)
                while rc == LSM_OK and lsm_csr_valid(pcursor):
                    lsm_csr_key(pcursor, <const void **>(&kbuf), &klen)
                    raw_key = kbuf[:klen]
                    if is_internal_key(raw_key):
                        # Bookkeeping records are never expired user data;
                        # leave the change feed and subscriptions untouched.
                        rc = lsm_csr_next(pcursor)
                        continue
                    rc = lsm_csr_value(pcursor, <const void **>(&vbuf), &vlen)
                    if rc == LSM_OK and not ttl_record_live(vbuf[:vlen],
                                                            now_ms):
                        batch.append(raw_key)
                        if len(batch) >= batch_size:
                            break
                    rc = lsm_csr_next(pcursor)
            finally:
                lsm_csr_close(pcursor)
                self._release_read()

            if not batch:
                break

            # Apply the batch in one explicit transaction. If another process
            # commits a newer snapshot meanwhile (BUSY), discard this stale
            # batch and let the outer loop re-scan from the current snapshot
            # rather than blindly overwriting keys another process changed.
            try:
                with self.transaction():
                    for raw_key in batch:
                        _check(lsm_delete(
                            self.db,
                            <char *>raw_key,
                            len(raw_key)))
                removed += len(batch)
                attempts = 0
            except IOError:
                attempts += 1
                if attempts >= 1000:
                    raise
                time.sleep(0.005)

        # ---- Phase 2: merge everything into one compact segment ----
        # The raw scan above leaves a cursor in the handle's cache; maintenance
        # operations refuse to run while any cursor structure is attached, so
        # drain it first.
        _check(lsm_csr_drain_cache(self.db))
        self._flush_retry()
        self.work_until_idle(1)
        self._checkpoint_retry(0)

        # ---- Phase 3: return free trailing blocks to the file system ----
        _check(lsm_compact_truncate(self.db))
        return removed

    cpdef expire_at(self, key):
        """
        Return the absolute expiration time of a key as ``(expires_ms, ttl_ms)``
        relative to the Unix epoch, or ``None`` if the key is not visible
        (missing or already expired) at the current read time.

        The returned tuple contains:

        * ``expires_ms``: wall-clock milliseconds at which the value expires,
          or ``0`` for a value that never expires.
        * ``ttl_ms``: remaining lifetime in milliseconds at the current read
          time (negative would mean expired; such keys return ``None``), or
          ``-1`` for a value that never expires.
        """
        cdef:
            lsm_cursor *pcursor = <lsm_cursor *>0
            bytes bkey = encode(key)
            char *kbuf
            char *vbuf
            int rc
            int vlen
            Py_ssize_t klen
            long long now_ms
            long long expires
            bytes stored

        now_ms = self._read_time()
        if is_internal_key(bkey):
            return None
        PyBytes_AsStringAndSize(bkey, &kbuf, &klen)
        lsm_csr_open(self.db, &pcursor)
        try:
            rc = lsm_csr_seek(pcursor, <void *>kbuf, klen, LSM_SEEK_EQ)
            if rc != LSM_OK or not lsm_csr_valid(pcursor):
                return None
            rc = lsm_csr_value(pcursor, <const void **>(&vbuf), &vlen)
            if rc != LSM_OK:
                return None
            stored = vbuf[:vlen]
            if not ttl_record_live(stored, now_ms):
                return None
            expires = ttl_expiry(stored)
            if expires == TTL_NO_EXPIRE:
                return (0, -1)
            return (expires, expires - now_ms)
        finally:
            lsm_csr_close(pcursor)
            self._release_read()

    cpdef begin(self):
        """
        Begin a transaction. Transactions can be nested.

        .. note::

            In most cases it is preferable to use the :py:meth:`transaction`
            context manager/decorator.
        """
        cdef int rc
        cdef int target = self.transaction_depth + 1
        # The C engine opens a read transaction as part of beginning the
        # write transaction. Freeze the read clock now so every read inside
        # the transaction uses one stable snapshot time.
        self._read_time()
        # Only advance the Python-side depth if the C engine actually opened
        # the level, so a BUSY error leaves the handle in a clean state.
        rc = lsm_begin(self.db, target)
        if rc != LSM_OK:
            self._read_now_ms = -1
            _check(rc)
        self.transaction_depth = target
        if target == 1:
                self._txn_capture_start = len(self._pending_changes)
        self._change_marks.append(len(self._pending_changes))

    cdef int _commit(self) except -1:
        cdef int was_top
        cdef int rc
        cdef int level
        if self.transaction_depth > 0:
            was_top = (self.transaction_depth == 1)
            level = self.transaction_depth
            if was_top:
                # Feed records share the top-level transaction, so they must
                # be written before it commits. A failure here aborts the
                # whole transaction, leaving no partial batch behind.
                try:
                    self._publish_changes()
                except:
                    self._rollback(False)
                    self._reset_txn_capture()
                    raise
            self.transaction_depth -= 1
            rc = lsm_commit(self.db, self.transaction_depth)
            if self._change_marks:
                self._change_marks.pop()
            if was_top:
                self._pending_changes = []
            if rc != LSM_OK:
                _check(rc)
            if was_top:
                # The engine ends the read transaction when the top-level
                # write transaction closes, so discard the frozen time and TTL
                # bookkeeping. The next read starts a fresh snapshot/clock.
                self._reset_write_ttl()
                self._read_now_ms = -1
            return 1
        return 0

    def commit(self):
        """
        Commit the inner-most transaction.

        :returns: Boolean indicating whether the changes were commited.
        """
        return self._commit() and True or False

    cdef int _rollback(self, bint keep_transaction) except -1:
        cdef int closing
        cdef int mark
        if self.transaction_depth > 0:
            closing = (not keep_transaction and
                       self.transaction_depth == 1)
            if not keep_transaction:
                self.transaction_depth -= 1
            _check(lsm_rollback(self.db, self.transaction_depth))
            # Drop the captured writes belonging to the rolled-back level;
            # they must never surface in the change feed.
            if not keep_transaction and self._change_marks:
                mark = self._change_marks.pop()
                if mark < len(self._pending_changes):
                    del self._pending_changes[mark:]
            if closing:
                # All TTL changes were rolled back, so discard any fixed
                # expiration and the frozen read time. Nothing written here
                # may survive with a stale deadline.
                self._reset_write_ttl()
                self._read_now_ms = -1
                self._reset_txn_capture()
            return 1
        return 0

    def rollback(self, bint keep_transaction=True):
        """
        Rollback the inner-most transaction. If `keep_transaction` is `True`,
        then the transaction will remain open after the changes were rolled
        back.

        :param bool keep_transaction: Whether the transaction will remain open
            after the changes are rolled back (default=True).
        :returns: Boolean indicating whether the changes were rolled back.
        """
        return self._rollback(keep_transaction) and True or False

    cpdef Transaction transaction(self):
        """
        Create a context manager that runs the wrapped block in a transaction.

        Example:

        .. code-block:: python

            with lsm_db.transaction() as txn:
                lsm_db['k1'] = 'v1'

            with lsm_db.transaction() as txn:
                lsm_db['k1'] = 'v1-1'
                txn.rollback()

            assert lsm_db['k1'] == 'v1'

        You can also use the :py:meth:`transaction` method as a decorator.
        If the wrapped function returns normally, the transaction is committed,
        otherwise it is rolled back.

        .. code-block:: python

            @lsm_db.transaction()
            def transfer_funds(from_account, to_account, amount):
                # transfer money...
                return
        """
        return Transaction.__new__(Transaction, self)

    cpdef Cursor cursor(self, bint reverse=False):
        """
        Create a cursor and return it as a context manager. After the wrapped
        block, the cursor is closed.

        :param bool reverse: Whether the cursor will iterate over keys in
            descending order.

        Example:

        .. code-block:: python

            with lsm_db.cursor() as cursor:
                for key, value in cursor.fetch_range('a', 'z'):
                    # do something with data...

            with lsm_db.cursor(reverse=True) as cursor:
                for key, value in cursor.fetch_range('z', 'a'):
                    # data is now ordered descending order.

        .. note::
            In general the :py:meth:`cursor` context manager should be used as
            it ensures cursors are properly cleaned up when you are done using
            them.

            LSM databases cannot be closed as long as there are any open
            cursors, so it is very important to close them when finished.
        """
        return Cursor.__new__(Cursor, self, reverse)

    # ------------------------------------------------------------------
    # Durable change feed / persistent subscriptions
    # ------------------------------------------------------------------
    cdef long long _load_ack(self, bytes name) except -2:
        """Return the stored acknowledgement position for ``name``.

        The position is the sequence number of the next change the consumer
        has *not* acknowledged; ``1`` means "nothing acknowledged yet"."""
        cdef:
            lsm_cursor *pcursor = <lsm_cursor *>0
            bytes bkey = ack_key(name)
            char *kbuf
            char *vbuf
            Py_ssize_t klen
            int vlen
            int rc
            bytes stored
        PyBytes_AsStringAndSize(bkey, &kbuf, &klen)
        lsm_csr_open(self.db, &pcursor)
        try:
            rc = lsm_csr_seek(pcursor, <void *>kbuf, klen, LSM_SEEK_EQ)
            if rc != LSM_OK or not lsm_csr_valid(pcursor):
                return 1
            rc = lsm_csr_value(pcursor, <const void **>(&vbuf), &vlen)
            if rc != LSM_OK or vlen != 8:
                return 1
            stored = vbuf[:vlen]
            return struct.unpack('>Q', stored)[0]
        finally:
            lsm_csr_close(pcursor)
            lsm_csr_drain_cache(self.db)

    cdef void _store_ack(self, bytes name, long long seq) except *:
        """Durably record that every change below ``seq`` was processed."""
        cdef:
            bytes bkey = ack_key(name)
            bytes bval = struct.pack('>Q', seq)
            char *kbuf
            Py_ssize_t klen
            int rc
            int attempts = 0
            int is_top = (self.transaction_depth == 0)
        PyBytes_AsStringAndSize(bkey, &kbuf, &klen)
        # An acknowledgement must be durable on its own, and it is
        # bookkeeping rather than a subscription write. The capture guard is
        # only needed while this helper opens its own transaction; when a
        # user transaction is already open the ack record joins it, and the
        # capture pause is left untouched so the user's own writes are still
        # recorded.
        self._capture_paused = True
        try:
            if is_top:
                # Retry while another process holds the writer lock, exactly
                # like a standalone insert(), but without capturing the ack
                # as a user change.
                while True:
                    attempts += 1
                    try:
                        self.begin()
                        break
                    except IOError:
                        if attempts >= 100000:
                            raise
                        time.sleep(0.005)
            rc = lsm_insert(self.db, kbuf, klen,
                            <char *>bval, len(bval))
            if rc != LSM_OK:
                if is_top and self.transaction_depth > 0:
                    self._rollback(False)
                _check(rc)
            if is_top:
                self.commit()
        finally:
            self._capture_paused = False

    cdef long long _feed_watermark(self) except -2:
        """Return the smallest sequence number not yet known to be committed.

        Feed records are inserted while their top-level write transaction is
        still open and become visible only when it commits. So if the largest
        sequence number currently visible is ``N``, every sequence up to ``N``
        belongs to a committed transaction, while ``N+1`` might still be
        being written. The returned value is therefore a safe exclusive upper
        bound: every visible record with a sequence below it is committed,
        and no committed batch straddles it."""
        cdef:
            lsm_cursor *pcursor = <lsm_cursor *>0
            bytes boundary = _prefix_end(CHANGE_MAGIC)
            char *bbuf
            char *kbuf
            Py_ssize_t blen
            int klen
            int rc
            long long maxseq = 0
        PyBytes_AsStringAndSize(boundary, &bbuf, &blen)
        lsm_csr_open(self.db, &pcursor)
        try:
            rc = lsm_csr_seek(pcursor, <void *>bbuf, blen, LSM_SEEK_LE)
            if rc == LSM_OK and lsm_csr_valid(pcursor):
                lsm_csr_key(pcursor, <const void **>(&kbuf), &klen)
                if (klen == CHANGE_KEY_LEN and
                        kbuf[:CHANGE_MAGIC_LEN] == CHANGE_MAGIC):
                    maxseq = struct.unpack(
                        '>Q', kbuf[CHANGE_MAGIC_LEN:CHANGE_KEY_LEN])[0]
        finally:
            lsm_csr_close(pcursor)
            lsm_csr_drain_cache(self.db)
        return maxseq + 1

    cpdef ChangeSubscription change_subscription(self, name):
        """Open a persistent subscription to the committed change stream.

        :param name: Consumer name. The acknowledgement position is stored
            under this name in the database, so re-opening a subscription
            with the same name resumes exactly where the previous one left
            off (after the last acknowledged batch).

        The returned :py:class:`ChangeSubscription` can be used as a context
        manager. Transactions are reported in commit order and each committed
        top-level transaction forms one complete batch; rolled-back writes are
        never reported. See :py:class:`ChangeSubscription` for details.
        """
        cdef bytes bname = encode(name)
        cdef ChangeSubscription sub
        if bname is None:
            raise ValueError('Subscription name may not be None.')
        sub = ChangeSubscription.__new__(ChangeSubscription, self, bname)
        sub._open()
        return sub


cdef class Cursor(object):
    """
    Wrapper around the `lsm_cursor` object.

    Functions :py:meth:`seek`, :py:meth:`first`, and :py:meth:`last` are
    *seek* functions. Whether or not :py:meth:`next` and :py:meth:`previous`
    may be called successfully depends on the most recent seek function called
    on the cursor. Specifically,

    * At least one seek function must have been called on the cursor.
    * To call ``next()``, the most recent call to a seek function must have
      been either ``first()`` or a call to ``seek()`` specifying ``SEEK_GE``.
    * To call ``previous()``, the most recent call to a seek function must have
      been either ``last()`` or a call to ``seek()`` specifying ``SEEK_LE``.

    Otherwise, if the above conditions are not met when ``next()`` or
    ``previous()`` is called, ``LSM_MISUSE`` is returned and the cursor
    position remains unchanged.

    For more information, see:

    http://www.sqlite.org/src4/doc/trunk/www/lsmusr.wiki#reading_from_a_database
    """
    cdef:
        LSM lsm
        lsm_cursor *cursor
        bint is_open
        bint _consumed
        readonly bint _reverse
        # Read time frozen when this cursor's read transaction began. Records
        # whose expiration is at or before this instant are invisible.
        long long _now_ms

    def __cinit__(self, LSM lsm, bint reverse):
        self.lsm = lsm
        self.cursor = <lsm_cursor *>0
        # Establish (or reuse) the connection's read transaction and freeze
        # the clock before the cursor touches any data.
        self._now_ms = lsm._read_time()
        lsm_csr_open(self.lsm.db, &self.cursor)
        self.is_open = True
        self._consumed = False
        self._reverse = reverse

    def __dealloc__(self):
        if self.is_open:
            lsm_csr_close(self.cursor)
            # Ensure a GC'd (never explicitly closed) cursor does not leave a
            # read transaction/frozen time behind on the connection.
            self.lsm._release_read()

    cdef int _open(self) except -1:
        """
        Open the cursor. In general this method does not need to be called
        by applications, as it is called automatically when a
        :py:class:`Cursor` is instantiated.
        """
        if self.is_open:
            return 0

        self._now_ms = self.lsm._read_time()
        _check(lsm_csr_open(self.lsm.db, &self.cursor))
        self.is_open = True
        return 1

    def open(self):
        return self._open() and True or False

    cdef int _close(self):
        """
        Close the cursor.

        .. note::

            If you are using the cursor as a context manager, then it is not
            necessary to call this method.

        .. warning::

            If a cursor is not closed, then the database cannot be closed
            properly.
        """
        if not self.is_open:
            return 0

        lsm_csr_close(self.cursor)
        self.is_open = False
        # If this was the last thing holding a read transaction open (no write
        # transaction in progress), release it so the next read observes a
        # fresh snapshot and current time.
        self.lsm._release_read()
        return 1

    def close(self):
        return self._close() and True or False

    def __enter__(self):
        """
        Expose the cursor as a context manager. After the wrapped block,
        the cursor will be closed, which is very important.
        """
        self._open()
        if self._reverse:
            self.last()
        else:
            self.first()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._close()

    def __iter__(self):
        """
        Iterate from the cursor's current position. The iterator returns
        successive key/value pairs.
        """
        # Raw validity: the cursor may currently sit on an expired record that
        # __next__ would otherwise need to step over.
        self._consumed = not lsm_csr_valid(self.cursor)
        return self

    def __next__(self):
        cdef int rc

        if self._consumed:
            raise StopIteration

        # If positioned on an expired record (e.g. right after a raw seek),
        # advance to the next live one before producing a value.
        if not self._at_live():
            if self._step(not self._reverse) == 0:
                self._consumed = True
                raise StopIteration

        key = self._key()
        value = self._value()
        try:
            if self._reverse:
                self.previous()
            else:
                self.next()
        except StopIteration:
            self._consumed = True

        return (key, value)

    cpdef int compare(self, key, int nlen=0):
        """
        Compare the given key with key at the cursor's current position.
        """
        cdef:
            bytes bkey = encode(key)
            char *kbuf
            int rc, res
            Py_ssize_t klen

        PyBytes_AsStringAndSize(bkey, &kbuf, &klen)

        if nlen == 0:
            nlen = klen
        rc = lsm_csr_cmp(
            self.cursor,
            kbuf,
            nlen,
            &res)
        _check(rc)
        return res

    cpdef seek(self, key, int method=LSM_SEEK_EQ):
        """
        Seek to the given key using the specified matching method. If the
        operation did not find a valid key, then a ``KeyError`` will be raised.

        * ``SEEK_EQ`` (default): match key based on equality. If no match is
            found then a ``KeyError`` is raised.
        * ``SEEK_LE``: if the key does not exist, return the largest key in the
            database that is *smaller* than the given key. If no smaller key
            exists, then a ``KeyError`` will be raised.
        * ``SEEK_GE``: if the key does not exist, return the smallest key in
            the database that is *larger* than the given key. If no larger key
            exists, then a ``KeyError`` will be raised.

        For more details, read:

        http://www.sqlite.org/src4/doc/trunk/www/lsmapi.wiki#lsm_csr_seek
        """
        cdef:
            bytes bkey = encode(key)
            char *kbuf
            Py_ssize_t klen
            int rc

        PyBytes_AsStringAndSize(bkey, &kbuf, &klen)

        _check(lsm_csr_seek(
            self.cursor,
            <void *>kbuf,  # For some reason a void ptr?
            klen,
            method))
        # Use the raw validity test here: an expired record is still a valid
        # physical landing point that the skip logic below must advance past.
        if not lsm_csr_valid(self.cursor):
            raise KeyError(key)

        if method == LSM_SEEK_EQ:
            # An exact match that has expired is simply absent.
            if not self._at_live():
                raise KeyError(key)
        else:
            # For approximate seeks, skip expired records in the direction the
            # cursor travels (GE -> forward, LE -> backward).
            self._position_live(method == LSM_SEEK_GE)
            if not lsm_csr_valid(self.cursor):
                raise KeyError(key)

    cpdef bint is_valid(self):
        """
        Return a boolean indicating whether the cursor is pointing at a
        valid, non-expired record.
        """
        return lsm_csr_valid(self.cursor) != 0 and self._at_live()

    cdef inline bint _at_live(self):
        """True if the cursor currently points at a live, user-visible
        record.  Expired records and change-feed bookkeeping records are not
        visible to ordinary traversal."""
        cdef:
            char *v
            int vlen
            char *k
            int klen
            bytes stored
            bytes key
        if not lsm_csr_valid(self.cursor):
            return False
        lsm_csr_key(self.cursor, <const void **>(&k), &klen)
        key = k[:klen]
        if is_internal_key(key):
            return False
        lsm_csr_value(self.cursor, <const void **>(&v), &vlen)
        stored = v[:vlen]
        return ttl_record_live(stored, self._now_ms)

    cdef inline int _step(self, bint forward) except -1:
        """Move one physical step in the requested direction, skipping any
        expired records. Returns 1 on reaching a live record, 0 at EOF."""
        cdef int rc
        while True:
            if forward:
                _check(lsm_csr_next(self.cursor))
            else:
                _check(lsm_csr_prev(self.cursor))
            if not lsm_csr_valid(self.cursor):
                return 0
            if self._at_live():
                return 1

    cdef inline void _position_live(self, bint forward) except *:
        """Assuming the cursor was just positioned by a seek/first/last call,
        advance (in the traversal direction) over expired records until a live
        record is found or the cursor becomes invalid."""
        while lsm_csr_valid(self.cursor) and not self._at_live():
            if self._step(forward) == 0:
                break

    cpdef first(self):
        """Jump to the first non-expired key in the database."""
        _check(lsm_csr_first(self.cursor))
        self._position_live(True)

    cpdef last(self):
        """Jump to the last non-expired key in the database."""
        _check(lsm_csr_last(self.cursor))
        self._position_live(False)

    cpdef next(self):
        """
        Advance the cursor to the next non-expired record. If no next record
        exists, then a ``StopIteration`` will be raised.

        If you encounter an Exception indicating *Misuse (21)* when calling
        this method, then you need to be sure that you are either calling
        :py:meth:`first` or :py:meth:`seek` with a seek method of ``SEEK_GE``.
        """
        if self._step(True) == 0:
            raise StopIteration

    cpdef previous(self):
        """
        Move the cursor to the previous non-expired record. If no previous
        record exists, then a ``StopIteration`` will be raised.

        If you encounter an Exception indicating *Misuse (21)* when calling
        this method, then you need to be sure that you are either calling
        :py:meth:`last` or :py:meth:`seek` with a seek method of ``SEEK_LE``.
        """
        if self._step(False) == 0:
            raise StopIteration

    def fetch_until(self, key):
        """
        This method returns a generator that yields key/value pairs obtained
        by iterating from the cursor's current position until it reaches
        the given ``key``.
        """
        cdef:
            int is_reverse = self._reverse
            int res
            int nkey

        if key is not None:
            nkey = len(key)

        while self.is_valid():
            if key is not None:
                res = self.compare(key, nkey)
                if not is_reverse and res > 0:
                    break
                elif is_reverse and res < 0:
                    break

            yield (self._key(), self._value())
            try:
                if not is_reverse:
                    self.next()
                else:
                    self.previous()
            except StopIteration:
                break

    def fetch_range(self, start, end):
        """
        Fetch a range of keys, inclusive of both the start and end keys. If
        the start key is not specified, then the first key will be used. If
        the end key is not specified, then all succeeding keys will be fetched.

        For complete details, see the docstring for
        :py:meth:`LSM.fetch_range`.
        """
        cdef int is_reverse = self._reverse
        cdef int seek_method = is_reverse and LSM_SEEK_LE or LSM_SEEK_GE

        # py3k
        s_lt_e = (start and end and start < end) or not start
        s_gt_e = (start and end and start > end) or not end

        if (is_reverse and s_lt_e) or (not is_reverse and s_gt_e):
            if start and end:
                start, end = end, start

        if not start:
            if is_reverse:
                self.last()
            else:
                self.first()
        else:
            try:
                self.seek(start, seek_method)
            except KeyError:
                return

        for key, value in self.fetch_until(end):
            yield (key, value)

    cdef inline _key(self):
        """Return the key at the cursor's current position."""
        cdef:
            char *k
            int klen

        lsm_csr_key(self.cursor, <const void **>(&k), &klen)
        return k[:klen]

    cdef inline _value(self):
        """Return the value at the cursor's current position (envelope
        unwrapped so callers only ever see the user value)."""
        cdef:
            char *v
            int vlen
            bytes stored

        lsm_csr_value(self.cursor, <const void **>(&v), &vlen)
        stored = v[:vlen]
        return ttl_unwrap(stored)

    def key(self):
        return self._key()

    def value(self):
        return self._value()

    def keys(self):
        """Return a generator that successively yields non-expired keys."""
        if lsm_csr_valid(self.cursor):
            if not self._at_live():
                self._position_live(not self._reverse)
            while lsm_csr_valid(self.cursor):
                yield self._key()
                try:
                    if self._reverse:
                        self.previous()
                    else:
                        self.next()
                except StopIteration:
                    break

    def values(self):
        """Return a generator that successively yields non-expired values."""
        if lsm_csr_valid(self.cursor):
            if not self._at_live():
                self._position_live(not self._reverse)
            while lsm_csr_valid(self.cursor):
                yield self._value()
                try:
                    if self._reverse:
                        self.previous()
                    else:
                        self.next()
                except StopIteration:
                    break


cdef class Change(object):
    """
    A single user write reported by :py:class:`ChangeSubscription`.

    Attributes:

    * ``key``: the affected key (``bytes``).
    * ``value``: the committed user value (``bytes``) for a ``b'put'``
      change, otherwise ``None``. Values are reported exactly as written;
      an expiring value is not wrapped in any internal envelope.
    * ``op``: ``b'put'``, ``b'delete'`` or ``b'delete_range'``. For a
      ``b'delete_range'`` change ``key`` is the lower bound and ``value`` is
      ``None``; the exclusive upper bound is exposed as ``range_end``.
    * ``expires_at``: absolute expiration (ms since the Unix epoch) that the
      value was committed with, or ``0`` for a value that never expires.
    * ``sequence``: the position of this change in the committed change
      stream. Sequences increase with commit order.
    * ``commit_sequence``: the sequence of the first change of the batch the
      change belongs to.
    """
    cdef:
        readonly bytes key
        readonly value
        readonly bytes op
        readonly long long expires_at
        readonly long long sequence
        readonly long long commit_sequence
        readonly range_end

    def __cinit__(self, bytes key, object value, bytes op, long long expires_at,
                  long long sequence, long long commit_sequence,
                  object range_end=None):
        self.key = key
        self.value = value
        self.op = op
        self.expires_at = expires_at
        self.sequence = sequence
        self.commit_sequence = commit_sequence
        self.range_end = range_end

    @property
    def is_delete(self):
        return self.op != b'put'

    @property
    def range_is_empty(self):
        """For a range delete, ``True`` if the range covers no keys at all."""
        return (self.op == b'delete_range' and
                self.range_end is not None and
                self.key >= self.range_end)

    def __iter__(self):
        # Tuple compatibility: unpack as (key, value, op).
        return iter((self.key, self.value, self.op))

    def __len__(self):
        return 3

    def __getitem__(self, index):
        return (self.key, self.value, self.op)[index]

    def __eq__(self, other):
        if isinstance(other, Change):
            return (self.key == (<Change>other).key
                    and self.value == (<Change>other).value
                    and self.op == (<Change>other).op
                    and self.expires_at == (<Change>other).expires_at)
        return NotImplemented

    def __repr__(self):
        return 'Change(op=%r, key=%r, value=%r, expires_at=%r, ' \
               'sequence=%r)' % (self.op, self.key, self.value,
                                 self.expires_at, self.sequence)


cdef class ChangeSubscription(object):
    """
    A persistent, acknowledged subscription to the database's committed
    change stream.

    Transactions are observed in database commit order. All user writes made
    by one top-level transaction are delivered together as one batch (a
    tuple of :py:class:`Change` objects); a rolled-back transaction never
    produces a batch. Batches only ever contain complete, committed
    transactions -- an uncommitted write or a partially applied transaction
    is never visible.

    The consumer's progress is stored in the database itself, so a
    subscription survives closing and re-opening the database or process.
    Batches are replayed until they have been acknowledged, and acknowledged
    batches never appear again.

    .. code-block:: python

        with db.change_subscription('reporting') as sub:
            while True:
                batch = sub.poll(timeout=5)
                if batch is None:
                    break
                for change in batch:
                    apply(change)
                sub.ack(batch)

    Instances are created with :py:meth:`LSM.change_subscription`.
    """
    cdef:
        LSM lsm
        readonly bytes name
        # Next sequence number the consumer has not acknowledged yet.
        long long _next_seq
        # Unacknowledged batches already read and handed to the application,
        # so that poll() does not return the same batch twice while it is
        # still pending an ack.
        list _buffered
        long long _handed_out
        bint _closed

    def __cinit__(self, LSM lsm, bytes name):
        self.lsm = lsm
        self.name = name
        self._buffered = []
        self._next_seq = 0
        self._handed_out = 0
        self._closed = True

    cdef int _open(self) except -1:
        if not self._closed:
            return 0
        if not self.lsm.is_open:
            raise IOError('Database is not open.')
        if not self.name:
            raise ValueError('Subscription name may not be empty.')
        if len(self.name) > 65535:
            raise ValueError('Subscription name is too long.')
        self._next_seq = self.lsm._load_ack(self.name)
        self._handed_out = self._next_seq
        self._buffered = []
        self._closed = False
        return 1

    def __enter__(self):
        self._open()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def __dealloc__(self):
        pass

    @property
    def is_open(self):
        return not self._closed

    def close(self):
        """Close the subscription. The acknowledgement position is already
        durable, so a later subscription with the same name resumes from the
        same place."""
        if not self._closed:
            self._closed = True
            self._buffered = []
        return True

    @property
    def position(self):
        """The sequence number of the next unacknowledged change."""
        self._open()
        return self._next_seq

    cdef list _scan_from(self, long long start, long long limit_seq,
                         int max_batches):
        """Read committed batches with sequence in ``[start, limit_seq)``.

        Only records with sequence ``< limit_seq`` are considered, so a batch
        that was still being written by an in-progress transaction is not
        partially observed (a committed batch has all of its records below
        the watermark; a transaction that has not committed has none)."""
        cdef:
            long long boundary_seq = limit_seq
            bytes bstart
            char *sbuf
            Py_ssize_t slen
            bytes raw_key
            bytes stored
            object decoded
            long long group
            int op
            long long expires
            bytes ukey
            object uval
            bytes opname
            object range_end
            long long seq
            lsm_cursor *pcursor = <lsm_cursor *>0
            char *kbuf
            char *vbuf
            int klen
            int vlen
            int rc
            list batches = []
            list current = []
            long long cur_group = -1
            Change change

        if start >= boundary_seq:
            return batches

        bstart = feed_key(start)
        PyBytes_AsStringAndSize(bstart, &sbuf, &slen)
        lsm_csr_open(self.lsm.db, &pcursor)
        try:
            rc = lsm_csr_seek(pcursor, <void *>sbuf, slen, LSM_SEEK_GE)
            while rc == LSM_OK and lsm_csr_valid(pcursor):
                lsm_csr_key(pcursor, <const void **>(&kbuf), &klen)
                raw_key = kbuf[:klen]
                if (klen != CHANGE_KEY_LEN or
                        raw_key[:CHANGE_MAGIC_LEN] != CHANGE_MAGIC):
                    break
                seq = struct.unpack(
                    '>Q', raw_key[CHANGE_MAGIC_LEN:CHANGE_KEY_LEN])[0]
                if seq >= boundary_seq:
                    break
                lsm_csr_value(pcursor, <const void **>(&vbuf), &vlen)
                stored = vbuf[:vlen]
                decoded = decode_change_record(stored)
                if decoded is None:
                    break
                group, op, expires, ukey, uval = decoded
                if op == CHANGE_OP_PUT:
                    opname = b'put'
                    range_end = None
                elif op == CHANGE_OP_DELETE:
                    opname = b'delete'
                    range_end = None
                    uval = None
                else:
                    opname = b'delete_range'
                    range_end = uval
                    uval = None
                change = Change(ukey, uval, opname, expires, seq, group,
                                range_end)
                if group != cur_group:
                    if current:
                        batches.append(tuple(current))
                        if len(batches) >= max_batches:
                            break
                    current = [change]
                    cur_group = group
                else:
                    current.append(change)
                rc = lsm_csr_next(pcursor)
        finally:
            lsm_csr_close(pcursor)
        if current and len(batches) < max_batches:
            batches.append(tuple(current))
        return batches

    def pending(self):
        """Iterate over every committed, unacknowledged batch, oldest first.

        The generator reads from a stable snapshot and advances its internal
        read position after each yielded batch, so a long feed is streamed
        rather than re-scanned. Acknowledgement does not happen implicitly
        (call :py:meth:`ack`)."""
        self._open()
        cdef long long pos = self._next_seq
        cdef long long limit
        cdef list batches
        cdef object batch
        while True:
            limit = self.lsm._feed_watermark()
            if pos >= limit:
                return
            batches = self._scan_from(pos, limit, 256)
            if not batches:
                return
            for batch in batches:
                yield batch
                pos = (<Change>batch[-1]).sequence + 1
            if len(batches) < 256:
                return

    def poll(self, timeout=0.0):
        """Return the next unacknowledged batch as a tuple of
        :py:class:`Change` objects, or ``None`` if no committed batch is
        available.

        Batches already returned by an earlier :py:meth:`poll` call remain
        pending until :py:meth:`ack` is called, but are not returned a
        second time by the same subscription object.

        :param float timeout: If greater than zero, wait up to this many
            seconds for a batch to become available.
        """
        cdef double deadline = 0.0
        cdef object batch
        self._open()
        if timeout and timeout > 0:
            deadline = time.time() + timeout
        while True:
            batch = self._next_pending_batch()
            if batch is not None:
                return batch
            if not timeout or timeout <= 0:
                return None
            if time.time() >= deadline:
                return None
            time.sleep(0.01)

    cdef _next_pending_batch(self):
        """Return the next committed batch not yet handed out, else None."""
        cdef long long limit
        if self._buffered:
            return self._buffered.pop(0)
        limit = self.lsm._feed_watermark()
        batches = self._scan_from(self._handed_out, limit, 2)
        if batches:
            self._handed_out = (<Change>batches[0][-1]).sequence + 1
            # Hand out one batch at a time, remembering the rest so repeated
            # polls do not re-deliver what is still awaiting an ack.
            self._buffered.extend(batches[1:])
            return batches[0]
        return None

    def ack(self, batch):
        """Acknowledge a batch returned by :py:meth:`poll` (or an iterable of
        change objects).

        Acknowledgement is durable: after :py:meth:`ack` returns, the batch
        can never be delivered again, even after the database is closed and
        re-opened. A batch that is not acknowledged is replayed.
        """
        cdef long long seq = -1
        cdef long long s
        cdef object item
        self._open()
        if batch is None:
            raise ValueError('Cannot acknowledge None.')
        for item in batch:
            s = (<Change>item).sequence
            if s > seq:
                seq = s
        if seq < 0:
            raise ValueError('Cannot acknowledge an empty batch.')
        self.lsm._store_ack(self.name, seq + 1)
        if seq + 1 > self._next_seq:
            self._next_seq = seq + 1
        # Anything at or below the acknowledgement point is no longer
        # pending, including batches buffered by this object. Delivered-but-
        # unacknowledged batches above the ack point stay consumed, so the
        # next poll() resumes after the highest batch handed out so far.
        self._buffered = [b for b in self._buffered
                          if (<Change>b[0]).sequence > seq]
        if self._handed_out < self._next_seq:
            self._handed_out = self._next_seq
        return True


cdef class Transaction(object):
    """
    Context manager and decorator to run the wrapped block in a transaction.
    LSM supports nested transactions, so the context manager/decorator can be
    mixed and matched and nested arbitrarily.

    Rather than instantiating this class directly, use
    :py:meth:`LSM.transaction`.

    Example:

    .. code-block:: python

        with lsm_db.transaction() as txn:
            lsm_db['k1'] = 'v1'

        with lsm_db.transaction() as txn:
            lsm_db['k1'] = 'v1-1'
            txn.rollback()

        assert lsm_db['k1'] == 'v1'
    """
    cdef LSM lsm

    def __cinit__(self, lsm):
        self.lsm = lsm

    def __enter__(self):
        self.lsm.begin()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type:
            self.rollback(False)
        else:
            try:
                self.commit(False)
            except:
                self.lsm._rollback(False)
                raise

    def __call__(self, fn):
        def inner(*args, **kwargs):
            with self:
                return fn(*args, **kwargs)
        return inner

    def commit(self, begin=True):
        """
        Commit the transaction and optionally open a new transaction.
        This is especially useful for context managers, where you may commit
        midway through a wrapped block of code, but want to retain
        transactional behavior for the rest of the block.
        """
        cdef int rc
        rc = self.lsm._commit()
        if begin:
            self.lsm.begin()
        return rc

    def rollback(self, begin=True):
        """
        Rollback the transaction and optionally retain the open transaction.
        This is especially useful for context managers, where you may rollback
        midway through a wrapped block of code, but want to retain the
        transactional behavior for the rest of the block.
        """
        return self.lsm._rollback(keep_transaction=begin)


SAFETY_OFF = LSM_SAFETY_OFF
SAFETY_NORMAL = LSM_SAFETY_NORMAL
SAFETY_FULL = LSM_SAFETY_FULL

SEEK_LEFAST = LSM_SEEK_LEFAST
SEEK_LE = LSM_SEEK_LE
SEEK_EQ = LSM_SEEK_EQ
SEEK_GE = LSM_SEEK_GE
"""ADD: # cython: profile=True to top of file to use with cProfile."""
