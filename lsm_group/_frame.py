"""On-disk record framing for WAL segments and sorted segment files.

Every record is a self-delimited, checksummed frame::

    magic   (2 bytes)  b'LS'
    version (1 byte)   0x01
    kind    (1 byte)   one of the KIND_* constants below
    payload (4 bytes)  big-endian uint32 length
    crc     (4 bytes)  big-endian CRC32 over kind + payload
    body    (payload bytes)

A reader stops at the first frame whose checksum does not match or whose
trailing bytes are incomplete: that is how a torn tail left by a crashed
process is detected and ignored atomically as one unit.

Payload formats (all integers big-endian; keys/values are opaque byte strings)
================================================================================

KIND_PUT / KIND_DELETE (per-database WAL and SST):
    db_id       uint16
    sequence    uint64     global commit sequence of the owning transaction
    expires_at  uint64     absolute ms epoch; 0 == never expires
    key_len     uint32
    value_len   uint32     0 for deletes
    key, value

KIND_COMMIT (group WAL only, the transaction commit marker):
    sequence    uint64
    n_members   uint32     databases participating (1 or 2)
    then n_members times:
        db_id   uint16
        n_ops   uint32

KIND_CODE_BIND / KIND_CODE_RELEASE (code-index.base and code-index.log):
    BIND:    sequence uint64, db_id uint16, code_len uint32, key_len uint32,
             then code, key
    RELEASE: sequence uint64, code_len uint32, then code
"""

import struct
import zlib

FRAME_MAGIC = b"LS"
FRAME_VERSION = 1

HEADER = struct.Struct(">2sBBII")  # magic, version, kind, payload_len, crc

KIND_PUT = 1
KIND_DELETE = 2
KIND_COMMIT = 3

# Device-code index log (code-index.log).  Every frame carries the original
# group commit sequence of the record change it mirrors, so the index can be
# replayed into a versioned, snapshot-consistent structure.
KIND_CODE_BIND = 4    # a permanent record owns (code -> db, key) at seq
KIND_CODE_RELEASE = 5  # the record that owned code at seq gave it up


class FrameError(Exception):
    """Raised on malformed framing; callers treat this as end-of-log/torn."""


def encode_frame(kind, payload):
    crc = zlib.crc32(struct.pack(">B", kind) + payload) & 0xFFFFFFFF
    return HEADER.pack(FRAME_MAGIC, FRAME_VERSION, kind, len(payload), crc) + payload


_PUT = struct.Struct(">HQQII")  # db_id, sequence, expires_at, key_len, val_len


def encode_op(db_id, sequence, expires_at, key, value):
    """Encode one put (value is bytes) or delete (value is None)."""
    kind = KIND_PUT if value is not None else KIND_DELETE
    value = value or b""
    payload = (
        _PUT.pack(db_id, sequence, expires_at or 0, len(key), len(value))
        + key
        + value
    )
    return encode_frame(kind, payload)


def decode_op_payload(payload):
    head = _PUT.size
    db_id, sequence, expires_at, key_len, val_len = _PUT.unpack(payload[:head])
    end = head + key_len
    key = payload[head:end]
    value = payload[end:end + val_len]
    if len(key) != key_len or len(value) != val_len:
        raise FrameError("truncated op body")
    return db_id, sequence, expires_at, key, value


_COMMIT_HEAD = struct.Struct(">QI")
_COMMIT_MEMBER = struct.Struct(">HI")


def encode_commit(sequence, members):
    """members: iterable of (db_id, op_count)."""
    members = list(members)
    parts = [_COMMIT_HEAD.pack(sequence, len(members))]
    for db_id, count in members:
        parts.append(_COMMIT_MEMBER.pack(db_id, count))
    return encode_frame(KIND_COMMIT, b"".join(parts))


def decode_commit_payload(payload):
    sequence, n_members = _COMMIT_HEAD.unpack(payload[:_COMMIT_HEAD.size])
    off = _COMMIT_HEAD.size
    members = []
    for _ in range(n_members):
        db_id, count = _COMMIT_MEMBER.unpack(
            payload[off:off + _COMMIT_MEMBER.size])
        off += _COMMIT_MEMBER.size
        members.append((db_id, count))
    if off != len(payload):
        raise FrameError("trailing bytes in commit frame")
    return sequence, members


# ---------------------------------------------------------------------------
# Device-code index frames
#
# KIND_CODE_BIND:
#     sequence    uint64     group commit sequence of the mirrored change
#     db_id       uint16     member database that owns the record
#     code_len    uint32     fixed 16 in practice, but framed generically
#     key_len     uint32
#     code, key
#
# KIND_CODE_RELEASE:
#     sequence    uint64
#     code_len    uint32
#     code
# ---------------------------------------------------------------------------

_CODE_BIND = struct.Struct(">QHII")
_CODE_RELEASE = struct.Struct(">QI")


def encode_code_bind(sequence, db_id, code, key):
    payload = (
        _CODE_BIND.pack(sequence, db_id, len(code), len(key))
        + code
        + key
    )
    return encode_frame(KIND_CODE_BIND, payload)


def decode_code_bind(payload):
    head = _CODE_BIND.size
    sequence, db_id, code_len, key_len = _CODE_BIND.unpack(payload[:head])
    off = head
    code = payload[off:off + code_len]
    off += code_len
    key = payload[off:off + key_len]
    if len(code) != code_len or len(key) != key_len:
        raise FrameError("truncated code bind body")
    return sequence, db_id, code, key


def encode_code_release(sequence, code):
    payload = _CODE_RELEASE.pack(sequence, len(code)) + code
    return encode_frame(KIND_CODE_RELEASE, payload)


def decode_code_release(payload):
    head = _CODE_RELEASE.size
    sequence, code_len = _CODE_RELEASE.unpack(payload[:head])
    code = payload[head:head + code_len]
    if len(code) != code_len:
        raise FrameError("truncated code release body")
    return sequence, code


def iter_frames(data):
    """Yield (kind, payload) tuples; stop cleanly at a torn/tail frame."""
    pos = 0
    size = len(data)
    header_size = HEADER.size
    while pos < size:
        if size - pos < header_size:
            return  # torn header: partial write
        magic, version, kind, payload_len, crc = HEADER.unpack_from(data, pos)
        if magic != FRAME_MAGIC or version != FRAME_VERSION:
            raise FrameError("bad frame magic/version at offset %d" % pos)
        end = pos + header_size + payload_len
        if end > size:
            return  # torn body
        payload = data[pos + header_size:end]
        if (zlib.crc32(struct.pack(">B", kind) + payload) & 0xFFFFFFFF) != crc:
            # Checksum mismatch means the frame was never fully persisted.
            return
        yield kind, payload
        pos = end
