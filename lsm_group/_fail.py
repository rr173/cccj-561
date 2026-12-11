"""Deterministic fault injection, used to simulate torn writes and crashes.

Fail points are addressed by a dotted name, e.g. ``wal.append.pre_fsync``.
Each fail point counts down: while it still has a positive budget, the next
hit fires its configured action.  Two actions exist:

``raise``
    Raise :class:`InjectedFault` immediately, modelling a process crash
    *before* the corresponding fsync/rename completed.
``discard``
    Silently drop the bytes that were about to be written, modelling a write
    that returns short (a torn page / torn WAL record).

Points come from two sources:

* the ``LSM_FAILPOINT`` environment variable, holding several
  ``name=action:count`` entries separated by ``;`` -- re-read on every check,
  which lets forked children inherit a fresh schedule and lets tests arm a
  fault after the engine modules were imported; env points are consumed once
  per process;
* explicit :meth:`~_FailPointRegistry.configure` calls, which keep their
  remaining-shot state in the process-local registry.
"""

import os


class InjectedFault(RuntimeError):
    """Raised when a fail point with action ``raise`` fires."""


class _FailPoint:
    __slots__ = ("name", "action", "remaining")

    def __init__(self, name, action, count):
        self.name = name
        self.action = action
        self.remaining = count

    def fire(self):
        if self.remaining <= 0:
            return False
        self.remaining -= 1
        if self.action == "raise":
            raise InjectedFault(
                "injected fault at %s (%d shot(s) left)"
                % (self.name, self.remaining))
        # "discard": tell the caller to skip the pending write entirely.
        return True


class _FailPointRegistry:
    def __init__(self):
        self._explicit = {}       # name -> _FailPoint (stateful)
        self._env_consumed = {}   # (name, action) -> shots already used

    def _parse_env(self):
        spec = os.environ.get("LSM_FAILPOINT", "")
        parsed = {}
        for entry in spec.split(";"):
            entry = entry.strip()
            if not entry:
                continue
            try:
                name, rest = entry.split("=", 1)
                if ":" in rest:
                    action, count = rest.rsplit(":", 1)
                    count = int(count)
                else:
                    action, count = rest, 1
            except ValueError:
                continue
            if action not in ("raise", "discard"):
                continue
            parsed[name.strip()] = (action, count)
        return parsed

    def configure(self, name, action, count=1):
        self._explicit[name] = _FailPoint(name, action, count)

    def _load_env(self):
        # Compatibility no-op: environment points are parsed lazily in
        # check(), so nothing has to be eagerly loaded by callers.
        return None

    def reset(self):
        self._explicit.clear()
        self._env_consumed.clear()

    def check(self, name):
        """Return True when the pending write at *name* must be discarded."""
        point = self._explicit.get(name)
        if point is not None:
            return point.fire()

        env = self._parse_env().get(name)
        if env is None:
            return False
        action, count = env
        used = self._env_consumed.get((name, action), 0)
        if used >= count:
            return False
        self._env_consumed[(name, action)] = used + 1
        if action == "raise":
            raise InjectedFault("injected fault at %s" % name)
        return True


REGISTRY = _FailPointRegistry()


def failpoint(name):
    """Fire the fail point *name*; True means "discard this write"."""
    return REGISTRY.check(name)
