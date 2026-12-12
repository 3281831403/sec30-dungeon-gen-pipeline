"""Store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Bounded store of per-key counters bound to one index.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat``.
``peek(kind, value) -> dict | None``
    Reads without touching counters or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries, most recently used last.
``dump() -> bytes``
    Encoding of :meth:`entries`.

The store is a bounded least-recently-used map.  ``capacity <= 0`` disables it;
``capacity == 1`` keeps only the most recent entry.  Entries are always a copy
of the index counters, so a stored counter can never disagree with the index.
"""

from __future__ import annotations

import json

from .ingest import bump

DEFAULT_CAPACITY = 48
HEADER = b"RMC1"


class Cache:
    """Bounded least-recently-used store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = int(capacity)
        self._items = {}
        self._stamped = -1

    @property
    def capacity(self):
        return self._capacity

    def _stale(self):
        """Whether the index has moved on since the entries were stored."""
        return self._stamped != getattr(self._index, "version", 0)

    def _touch(self, key):
        slot = self._items.pop(key)
        self._items[key] = slot
        return slot

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        if self._stale():
            self._items.clear()
            self._stamped = getattr(self._index, "version", 0)
        slot = self._items.get((kind, value))
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        return dict(self._touch((kind, value)))

    def store(self, kind, value, stat, meter=None):
        if self._capacity <= 0:
            return
        if self._stale():
            self._items.clear()
        self._stamped = getattr(self._index, "version", 0)
        key = (kind, value)
        self._items.pop(key, None)
        self._items[key] = {"kind": kind, "n": int(stat["n"]),
                            "top": list(stat["top"])}
        while len(self._items) > self._capacity:
            self._items.pop(next(iter(self._items)))

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        return None if slot is None else dict(slot)

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot["kind"], key[1], slot["n"], list(slot["top"]))
                for key, slot in self._items.items()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top] for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
