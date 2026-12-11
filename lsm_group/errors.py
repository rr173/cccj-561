"""Exception hierarchy for the grouped LSM-DB engine."""


class LSMError(Exception):
    """Base class for every error raised by this package."""


class Conflict(LSMError):
    """A serialization conflict.

    Raised for two distinct situations, both of which the caller may retry:

    * an atomic :meth:`~lsm_group.group.DatabaseGroup.move_range` finds a
      pre-existing readable value in the archive for one of the keys being
      moved (the *archive conflict* required by the specification), or
    * a concurrent writer committed an overlapping change between the scan and
      the commit phase of a range move.

    Nothing was committed by the call that raises this; both databases keep
    exactly the state they had before that attempt.
    """


class RetryableConflict(Conflict):
    """An optimistic-locking conflict against a concurrent range move.

    The write itself was valid, but a move in progress scanned the affected
    range after an earlier revision of the data; retrying the same write
    (typically after a short back-off) will either succeed or conflict again.
    No partial write is ever visible.
    """


class CorruptionError(LSMError):
    """On-disk data fails its checksum or framing validation on open."""


class ClosedError(LSMError):
    """An operation was attempted on a closed group or read transaction."""


class SnapshotUnavailable(LSMError):
    """A read transaction can no longer be opened at a registered snapshot."""
