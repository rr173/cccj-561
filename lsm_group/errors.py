"""Exception hierarchy for the grouped LSM-DB engine."""


class LSMError(Exception):
    """Base class for every error raised by this package."""


class Conflict(LSMError):
    """A serialization conflict.

    Raised for two distinct situations:

    * an atomic :meth:`~lsm_group.group.DatabaseGroup.move_range` finds a
      pre-existing readable value in the archive for one of the keys being
      moved (the *archive conflict* required by the specification), or
    * a concurrent writer committed an overlapping change between the scan and
      the commit phase of a range move.

    Nothing was committed by the call that raises this; both databases keep
    exactly the state they had before that attempt.  The move-related
    subclasses are retryable; the code-index subclasses are definitive and
    stay in effect until the offending data changes.
    """


class RetryableConflict(Conflict):
    """An optimistic-locking conflict against a concurrent range move.

    The write itself was valid, but a move in progress scanned the affected
    range after an earlier revision of the data; retrying the same write
    (typically after a short back-off) will either succeed or conflict again.
    No partial write is ever visible.
    """


class CodeConflict(Conflict):
    """A device-code uniqueness violation.

    Two different records would have to own the same 16-byte device code at
    the same time.  The rejected write committed nothing: no archive changed
    and the code stays bound to its previous owner.  This is a definitive
    conflict -- retrying the identical write cannot succeed; the colliding
    record has to be corrected or removed first.
    """


class IndexConflict(Conflict):
    """Enabling the code index found a pre-existing duplicate device code.

    The group is left with the code index disabled and every confirmed record
    fully readable.  After the duplicates named in the error are corrected,
    :meth:`~lsm_group.group.DatabaseGroup.enable_code_index` may be called
    again.
    """


class IndexNotEnabled(LSMError):
    """A code lookup (or code-guarded write) was attempted while the unique
    device-code index is disabled for the group."""


class CorruptionError(LSMError):
    """On-disk data fails its checksum or framing validation on open."""


class ClosedError(LSMError):
    """An operation was attempted on a closed group or read transaction."""


class SnapshotUnavailable(LSMError):
    """A read transaction can no longer be opened at a registered snapshot."""
