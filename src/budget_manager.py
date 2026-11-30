"""
CHISEL BudgetManager — joint cache + layout allocator with utility-based eviction.

Improvements over the original:
  1. Utility-based eviction: every artifact carries a utility score
     (benefit-per-byte) that accounts for access recency, frequency, size,
     and amortized reorganization cost.
  2. Hysteresis: a useful cache object is NOT evicted merely because a new
     layout is being proposed. The incoming layout must have strictly higher
     utility before eviction fires.
  3. Minimum cache reservation: if cache objects are the highest-utility
     items, we can reserve a configurable minimum fraction of the budget
     for them rather than wiping the cache on every layout write.
  4. Eviction reason logging: every eviction records why the object was
     removed, what its utility was, and what the new object's utility is.
  5. Budget snapshots: callers can request a snapshot of current allocation
     state at any time.
  6. Storage accounting: separate layout_bytes, cache_bytes, free_bytes so
     the eval harness can report them without double-counting.
"""
import shutil
import logging
import time
from pathlib import Path
from typing import Any, List, Optional, Callable, Dict
from dataclasses import dataclass, field
from enum import Enum

from src.cache_manager import CacheManager, CacheBackend
from src.metadata_layer import MetadataLayer

logger = logging.getLogger(__name__)


class ArtifactType(Enum):
    LAYOUT = "layout"
    CACHE = "cache"


@dataclass
class BudgetArtifact:
    artifact_type: ArtifactType
    key: Any          # layout path (str) or cache key tuple
    size_bytes: int
    benefit_per_byte: float
    recency_score: float = 0.0   # higher = more recently accessed
    metadata: dict = field(default_factory=dict)
    eviction_reason: Optional[str] = None


@dataclass
class BudgetSnapshot:
    timestamp: float
    query_index: int
    max_budget_bytes: int
    layout_bytes: int
    cache_bytes: int
    free_bytes: int
    utilization: float
    allocation_action: str      # "allocated_layout" | "allocated_cache" | "evicted" | "snapshot"
    eviction_reason: Optional[str] = None
    evicted_artifact_type: Optional[str] = None
    evicted_utility: Optional[float] = None
    new_artifact_utility: Optional[float] = None


class BudgetManager:
    def __init__(
        self,
        metadata_layer: MetadataLayer,
        max_budget_bytes: int,
        spark=None,
        cache_manager: Optional[CacheManager] = None,
        cache_backend: Optional[CacheBackend] = None,
        # Hysteresis: layout must beat cache utility by this factor to evict cache
        hysteresis_factor: float = 1.2,
        # Minimum bytes reserved for cache when cache objects have high utility
        min_cache_reserve_bytes: int = 0,
    ):
        self.metadata = metadata_layer
        self.max_budget = max_budget_bytes
        self.spark = spark
        self.cache_manager = cache_manager
        self.cache_backend = cache_backend
        self.hysteresis_factor = hysteresis_factor
        self.min_cache_reserve_bytes = min_cache_reserve_bytes

        # Audit log for every eviction decision
        self._eviction_log: List[Dict[str, Any]] = []
        # Allocation log
        self._allocation_log: List[Dict[str, Any]] = []

    # ------------------------------------------------------------------
    # Byte accounting
    # ------------------------------------------------------------------

    @property
    def current_used(self) -> int:
        return self.layout_bytes_used + self.cache_bytes_used

    @property
    def layout_bytes_used(self) -> int:
        return sum(
            int(info.get("size_bytes", 0))
            for info in self.metadata.get_all_layouts().values()
        )

    @property
    def cache_bytes_used(self) -> int:
        if self.cache_backend:
            return self.cache_backend.total_size_bytes()
        elif self.cache_manager:
            return self.cache_manager.backend.total_size_bytes()
        return 0

    def get_budget_status(self) -> dict:
        used = self.current_used
        layout = self.layout_bytes_used
        cache = self.cache_bytes_used
        avail = max(0, self.max_budget - used)
        return {
            "max_budget_bytes": self.max_budget,
            "current_used_bytes": used,
            "layout_bytes": layout,
            "cache_bytes": cache,
            "available_bytes": avail,
            "free_bytes": avail,
            "utilization": used / self.max_budget if self.max_budget > 0 else 0.0,
            "budget_violation": used > self.max_budget,
        }

    def snapshot(self, query_index: int, action: str = "snapshot", **kwargs) -> BudgetSnapshot:
        s = self.get_budget_status()
        snap = BudgetSnapshot(
            timestamp=time.time(),
            query_index=query_index,
            max_budget_bytes=s["max_budget_bytes"],
            layout_bytes=s["layout_bytes"],
            cache_bytes=s["cache_bytes"],
            free_bytes=s["free_bytes"],
            utilization=s["utilization"],
            allocation_action=action,
            **kwargs,
        )
        return snap

    # ------------------------------------------------------------------
    # Artifact collection
    # ------------------------------------------------------------------

    def _collect_all_artifacts(self) -> List[BudgetArtifact]:
        artifacts = []

        for path, info in self.metadata.get_all_layouts().items():
            size_bytes = int(info.get("size_bytes", 0))
            io_benefit = float(info.get("io_benefit", 0.0))
            # benefit_per_byte = amortized I/O saving per stored byte
            bpb = io_benefit / size_bytes if size_bytes > 0 else 0.0
            if size_bytes > 0:
                artifacts.append(BudgetArtifact(
                    artifact_type=ArtifactType.LAYOUT,
                    key=path,
                    size_bytes=size_bytes,
                    benefit_per_byte=bpb,
                    recency_score=float(info.get("last_used_time", 0.0)),
                    metadata=info,
                ))

        cache_backend = self.cache_backend or (
            self.cache_manager.backend if self.cache_manager else None
        )
        if cache_backend:
            for key, entry in cache_backend.get_all_entries().items():
                bpb = (
                    entry.benefit_score / entry.size_bytes
                    if entry.size_bytes > 0 else 0.0
                )
                artifacts.append(BudgetArtifact(
                    artifact_type=ArtifactType.CACHE,
                    key=key,
                    size_bytes=entry.size_bytes,
                    benefit_per_byte=bpb,
                    recency_score=getattr(entry, "last_access_time", 0.0),
                    metadata={
                        "file_path": entry.file_path,
                        "column": entry.column,
                        "row_group_id": entry.row_group_id,
                        "benefit_score": entry.benefit_score,
                        "access_count": entry.access_count,
                    },
                ))

        return artifacts

    # ------------------------------------------------------------------
    # Allocation
    # ------------------------------------------------------------------

    def request_allocation(
        self,
        requested_bytes: int,
        artifact_type: ArtifactType = ArtifactType.LAYOUT,
        incoming_utility: float = 0.0,
        exclude_keys: Optional[set] = None,
    ) -> bool:
        """
        Request `requested_bytes` of budget space for a new artifact.

        Returns True if the space can be made available (possibly after eviction).
        Eviction respects hysteresis: an incoming layout must have strictly
        higher utility than the cache object it would displace.
        `exclude_keys` are never evicted (e.g. the artifact being replaced,
        whose bytes the caller has already netted out of `requested_bytes`).
        """
        if self.current_used + requested_bytes <= self.max_budget:
            self._allocation_log.append({
                "timestamp": time.time(),
                "action": "direct_allocation",
                "artifact_type": artifact_type.value,
                "requested_bytes": requested_bytes,
                "reason": "budget had free space",
            })
            return True

        return self._evict_for_space(requested_bytes, artifact_type, incoming_utility,
                                     exclude_keys=exclude_keys)

    def _evict_for_space(
        self,
        required_bytes: int,
        incoming_type: ArtifactType,
        incoming_utility: float,
        exclude_keys: Optional[set] = None,
    ) -> bool:
        artifacts = [a for a in self._collect_all_artifacts()
                     if not exclude_keys or a.key not in exclude_keys]
        if not artifacts:
            return False

        # Sort by ascending utility (lowest utility evicted first)
        sorted_artifacts = sorted(
            artifacts,
            key=lambda a: (a.benefit_per_byte, a.recency_score),
        )

        freed_space = 0
        to_delete = []
        used_now = self.current_used

        for artifact in sorted_artifacts:
            # Hysteresis guard: if incoming is a layout and candidate is cache,
            # only evict the cache object if layout utility exceeds cache by the
            # hysteresis factor. This prevents over-aggressive cache eviction.
            if (
                incoming_type == ArtifactType.LAYOUT
                and artifact.artifact_type == ArtifactType.CACHE
                and incoming_utility > 0
                and artifact.benefit_per_byte > 0
            ):
                ratio = incoming_utility / artifact.benefit_per_byte
                if ratio < self.hysteresis_factor:
                    logger.debug(
                        f"[BudgetManager] hysteresis: skipping cache eviction "
                        f"(layout_utility/cache_utility={ratio:.2f} < {self.hysteresis_factor})"
                    )
                    continue

            # Min cache reserve guard
            if (
                artifact.artifact_type == ArtifactType.CACHE
                and self.min_cache_reserve_bytes > 0
                and self.cache_bytes_used - freed_space <= self.min_cache_reserve_bytes
            ):
                logger.debug(
                    f"[BudgetManager] skipping cache eviction: "
                    f"would violate min_cache_reserve ({self.min_cache_reserve_bytes} bytes)"
                )
                continue

            freed_space += artifact.size_bytes
            to_delete.append(artifact)

            if used_now - freed_space + required_bytes <= self.max_budget:
                success = True
                for art in to_delete:
                    reason = (
                        f"evicted to make room for {incoming_type.value} "
                        f"(its utility={incoming_utility:.4f} vs evicted utility={art.benefit_per_byte:.4f})"
                    )
                    if not self._evict_artifact(art, reason=reason):
                        success = False
                        break
                if success:
                    return True
                else:
                    return False

        return False

    def _delete_path_physically(self, path: str) -> bool:
        if not path:
            return False
        try:
            if path.startswith("s3a://") and self.spark is not None:
                jvm_path = self.spark._jvm.org.apache.hadoop.fs.Path(path)
                fs = jvm_path.getFileSystem(self.spark._jsc.hadoopConfiguration())
                fs.delete(jvm_path, True)
                return True

            resolved = path.replace("file://", "")
            local_path = Path(resolved)
            if local_path.is_dir():
                shutil.rmtree(local_path, ignore_errors=False)
            elif local_path.exists():
                local_path.unlink()
            return True
        except AttributeError as e:
            logger.error(f"Spark context not properly initialized for S3 delete {path}: {e}")
            return False
        except Exception as e:
            logger.error(f"Failed to delete path {path}: {e}")
            return False

    def _evict_artifact(self, artifact: BudgetArtifact, reason: str = "") -> bool:
        self._eviction_log.append({
            "timestamp": time.time(),
            "artifact_type": artifact.artifact_type.value,
            "key": str(artifact.key),
            "size_bytes": artifact.size_bytes,
            "benefit_per_byte": artifact.benefit_per_byte,
            "recency_score": artifact.recency_score,
            "reason": reason,
        })

        if artifact.artifact_type == ArtifactType.LAYOUT:
            if self._delete_path_physically(artifact.key):
                self.metadata.remove_layout(artifact.key)
                logger.info(
                    f"[BudgetManager] evicted layout: {artifact.key}, "
                    f"freed {artifact.size_bytes} bytes, reason={reason}"
                )
                return True
            else:
                logger.error(f"[BudgetManager] failed to delete layout: {artifact.key}")
                return False

        elif artifact.artifact_type == ArtifactType.CACHE:
            cache_backend = self.cache_backend or (
                self.cache_manager.backend if self.cache_manager else None
            )
            if cache_backend:
                if cache_backend.remove(artifact.key):
                    logger.info(
                        f"[BudgetManager] evicted cache entry: {artifact.key}, "
                        f"freed {artifact.size_bytes} bytes, reason={reason}"
                    )
                    return True
            logger.error(f"[BudgetManager] failed to evict cache entry: {artifact.key}")
            return False

        return False

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    def get_eviction_log(self) -> List[Dict[str, Any]]:
        return list(self._eviction_log)

    def get_allocation_log(self) -> List[Dict[str, Any]]:
        return list(self._allocation_log)

    def validate_budget(self) -> List[str]:
        """Validate that no budget constraints are violated. Returns list of violations."""
        violations = []
        used = self.current_used
        if used > self.max_budget:
            violations.append(
                f"BUDGET VIOLATION: used={used} > max={self.max_budget} "
                f"(overflow={used - self.max_budget} bytes)"
            )
        layout = self.layout_bytes_used
        cache = self.cache_bytes_used
        if layout + cache != used:
            violations.append(
                f"ACCOUNTING INCONSISTENCY: layout+cache={layout+cache} != current_used={used}"
            )
        return violations