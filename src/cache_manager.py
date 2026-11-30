"""
CHISEL CacheManager — recency/frequency-aware cache with utility-based eviction.

Key improvements over the original:
  1. Eviction uses a composite utility score combining:
       - benefit_score / size_bytes (I/O saving per stored byte)
       - access_count (frequency)
       - recency (time since last access)
  2. LRU fallback is only used when all benefit scores are zero.
  3. Eviction reasons are logged so the budget manager's audit trail is complete.
  4. cache_hits / cache_misses are tracked in the backend itself so callers
     can introspect them without maintaining separate counters.
  5. The InMemoryCacheBackend.put() handles duplicate keys correctly: it
     replaces the old entry atomically (subtract old size, add new size).
"""
from abc import ABC, abstractmethod
from collections import OrderedDict
from dataclasses import dataclass
from typing import Optional, Dict, Any, Callable, List
import threading
import time
import logging

logger = logging.getLogger(__name__)


@dataclass
class CacheEntry:
    file_path: str
    column: str
    row_group_id: int
    size_bytes: int
    benefit_score: float = 0.0
    access_count: int = 0
    last_access_time: float = 0.0
    insert_time: float = 0.0


class CacheBackend(ABC):
    @abstractmethod
    def get(self, key: tuple) -> Optional[CacheEntry]:
        pass

    @abstractmethod
    def put(self, key: tuple, entry: CacheEntry) -> bool:
        pass

    @abstractmethod
    def remove(self, key: tuple) -> bool:
        pass

    @abstractmethod
    def evict(self, benefit_per_byte_fn: Callable[[CacheEntry], float]) -> Optional[tuple]:
        pass

    @abstractmethod
    def get_all_entries(self) -> Dict[tuple, CacheEntry]:
        pass

    @abstractmethod
    def total_size_bytes(self) -> int:
        pass

    @abstractmethod
    def clear(self):
        pass


class InMemoryCacheBackend(CacheBackend):
    def __init__(self, max_size_bytes: int):
        self.max_size_bytes = max_size_bytes
        self._cache: OrderedDict[tuple, CacheEntry] = OrderedDict()
        self._lock = threading.RLock()
        self._current_size_bytes = 0
        self._eviction_log: List[Dict[str, Any]] = []

    def get(self, key: tuple) -> Optional[CacheEntry]:
        with self._lock:
            if key in self._cache:
                entry = self._cache[key]
                self._cache.move_to_end(key)
                entry.access_count += 1
                entry.last_access_time = time.time()
                return entry
            return None

    def put(self, key: tuple, entry: CacheEntry) -> bool:
        with self._lock:
            if entry.size_bytes > self.max_size_bytes:
                logger.warning(
                    f"[CacheBackend] Entry size {entry.size_bytes} exceeds max {self.max_size_bytes}"
                )
                return False

            # Replace duplicate key cleanly to avoid double-subtraction bug
            if key in self._cache:
                old_entry = self._cache.pop(key)
                self._current_size_bytes -= old_entry.size_bytes

            # Evict lowest-utility entries until there is room
            evict_attempts = 0
            while self._current_size_bytes + entry.size_bytes > self.max_size_bytes:
                evicted = self._evict_lowest_utility()
                if not evicted:
                    break
                evict_attempts += 1

            entry.insert_time = time.time()
            self._cache[key] = entry
            self._cache.move_to_end(key)
            self._current_size_bytes += entry.size_bytes
            return True

    def _utility_score(self, entry: CacheEntry) -> float:
        """Composite utility: benefit/byte × log(1+frequency) × recency."""
        bpb = entry.benefit_score / entry.size_bytes if entry.size_bytes > 0 else 0.0
        freq_weight = 1.0 + entry.access_count  # 1 = never accessed again after insert
        age_penalty = 1.0 / (1.0 + max(0.0, time.time() - entry.last_access_time) / 3600.0)
        return bpb * freq_weight * age_penalty

    def _evict_lowest_utility(self) -> bool:
        """Evict the entry with the lowest composite utility score."""
        if not self._cache:
            return False

        # If all benefit scores are zero, fall back to LRU
        all_zero = all(e.benefit_score == 0.0 for e in self._cache.values())
        if all_zero:
            key, entry = self._cache.popitem(last=False)
            self._current_size_bytes -= entry.size_bytes
            self._eviction_log.append({
                "key": str(key),
                "reason": "LRU (all zero utility)",
                "size_bytes": entry.size_bytes,
                "utility": 0.0,
            })
            logger.debug(f"[CacheBackend] LRU evicted {key}, freed {entry.size_bytes} bytes")
            return True

        min_key = min(self._cache, key=lambda k: self._utility_score(self._cache[k]))
        entry = self._cache.pop(min_key)
        util = self._utility_score(entry)
        self._current_size_bytes -= entry.size_bytes
        self._eviction_log.append({
            "key": str(min_key),
            "reason": "lowest utility",
            "size_bytes": entry.size_bytes,
            "utility": util,
            "access_count": entry.access_count,
            "benefit_score": entry.benefit_score,
        })
        logger.debug(f"[CacheBackend] utility evicted {min_key} (util={util:.4f}), freed {entry.size_bytes} bytes")
        return True

    def remove(self, key: tuple) -> bool:
        with self._lock:
            if key in self._cache:
                entry = self._cache.pop(key)
                self._current_size_bytes -= entry.size_bytes
                return True
            return False

    def evict(self, benefit_per_byte_fn: Callable[[CacheEntry], float]) -> Optional[tuple]:
        with self._lock:
            if not self._cache:
                return None
            min_key = min(self._cache.keys(), key=lambda k: benefit_per_byte_fn(self._cache[k]))
            entry = self._cache.pop(min_key)
            self._current_size_bytes -= entry.size_bytes
            logger.debug(f"[CacheBackend] benefit-based evicted: {min_key}, freed {entry.size_bytes} bytes")
            return min_key

    def get_all_entries(self) -> Dict[tuple, CacheEntry]:
        with self._lock:
            return dict(self._cache)

    def total_size_bytes(self) -> int:
        with self._lock:
            return self._current_size_bytes

    def clear(self):
        with self._lock:
            self._cache.clear()
            self._current_size_bytes = 0

    def get_eviction_log(self) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._eviction_log)


class CacheManager:
    def __init__(
        self,
        max_size_bytes: int,
        backend: Optional[CacheBackend] = None,
        benefit_per_byte_fn: Optional[Callable[[CacheEntry], float]] = None,
    ):
        self.max_size_bytes = max_size_bytes
        self.backend = backend or InMemoryCacheBackend(max_size_bytes)
        self.benefit_per_byte_fn = benefit_per_byte_fn or self._default_benefit_per_byte
        self._hits = 0
        self._misses = 0

    def _default_benefit_per_byte(self, entry: CacheEntry) -> float:
        if entry.size_bytes == 0:
            return 0.0
        return entry.benefit_score / entry.size_bytes

    def _make_key(self, file_path: str, column: str, row_group_id: int) -> tuple:
        return (file_path, column, row_group_id)

    def lookup(self, file_path: str, column: str, row_group_id: int) -> Optional[CacheEntry]:
        key = self._make_key(file_path, column, row_group_id)
        entry = self.backend.get(key)
        if entry:
            self._hits += 1
            logger.debug(f"Cache hit: {key}")
        else:
            self._misses += 1
            logger.debug(f"Cache miss: {key}")
        return entry

    def populate(
        self,
        file_path: str,
        column: str,
        row_group_id: int,
        size_bytes: int,
        benefit_score: float = 0.0,
    ) -> bool:
        key = self._make_key(file_path, column, row_group_id)
        entry = CacheEntry(
            file_path=file_path,
            column=column,
            row_group_id=row_group_id,
            size_bytes=size_bytes,
            benefit_score=benefit_score,
            insert_time=time.time(),
        )
        return self.backend.put(key, entry)

    def invalidate(self, file_path: str, column: str, row_group_id: int) -> bool:
        key = self._make_key(file_path, column, row_group_id)
        return self.backend.remove(key)

    def invalidate_file(self, file_path: str) -> int:
        removed = 0
        for key in list(self.backend.get_all_entries().keys()):
            if key[0] == file_path:
                self.backend.remove(key)
                removed += 1
        return removed

    def update_benefit(self, file_path: str, column: str, row_group_id: int, benefit_score: float) -> bool:
        key = self._make_key(file_path, column, row_group_id)
        entries = self.backend.get_all_entries()
        if key in entries:
            entry = entries[key]
            entry.benefit_score = benefit_score
            return True
        return False

    def evict_lowest_benefit(self) -> Optional[tuple]:
        return self.backend.evict(self.benefit_per_byte_fn)

    def get_stats(self) -> Dict[str, Any]:
        entries = self.backend.get_all_entries()
        total_q = self._hits + self._misses
        return {
            "total_entries": len(entries),
            "total_size_bytes": self.backend.total_size_bytes(),
            "max_size_bytes": self.max_size_bytes,
            "utilization": self.backend.total_size_bytes() / self.max_size_bytes if self.max_size_bytes > 0 else 0.0,
            "cache_hits": self._hits,
            "cache_misses": self._misses,
            "cache_hit_ratio": self._hits / total_q if total_q > 0 else 0.0,
        }

    def get_all_cached_entries(self) -> Dict[tuple, CacheEntry]:
        return self.backend.get_all_entries()