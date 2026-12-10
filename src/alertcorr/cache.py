"""Bounded store for assembled result lists.

The store is a deterministic LRU with a hard resident count: a capacity of 0
means nothing is retained (every lookup misses); positive capacities evict the
least recently used key when a new key is admitted.  Eviction policy never
affects answers, because every cached value is the complete answer for its full
condition key and recomputation is a pure function of the index.

The pipeline hands callers defensive copies of stored lists, so a caller mutating
a returned list can never perturb a later conclusion.
"""

from __future__ import annotations

from collections import OrderedDict


class Cache:
    """A small key/value store with bounded resident count."""

    def __init__(self, capacity=8):
        self.capacity = int(capacity)
        self._data = OrderedDict()
        self.hits = 0
        self.misses = 0

    def get(self, key):
        if key in self._data:
            self.hits += 1
            self._data.move_to_end(key)
            return self._data[key]
        self.misses += 1
        return None

    def put(self, key, value):
        if self.capacity <= 0:
            return
        if key in self._data:
            self._data[key] = value
            self._data.move_to_end(key)
            return
        self._data[key] = value
        while len(self._data) > self.capacity:
            self._data.popitem(last=False)

    def stats(self):
        return {"hits": self.hits, "misses": self.misses, "size": len(self._data)}

    def keys(self):
        return sorted(self._data.keys(), key=repr)
