import json
import logging
import os
from pathlib import Path
from contextlib import contextmanager
from typing import Optional

try:
    import fcntl  # POSIX only; absent on Windows
except ImportError:  # pragma: no cover
    fcntl = None

logger = logging.getLogger(__name__)


class MetadataLayer:
    def __init__(self, metadata_path: str = "metadata.json"):
        self.metadata_path = str(metadata_path)
        self.registry = {}
        self._lock_path = Path(self.metadata_path + ".lock")
        self._lock_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock_path.touch(exist_ok=True)
        self._load_unlocked()

    def _load_unlocked(self):
        """Load without locking (for initialization)."""
        path = Path(self.metadata_path)
        if not path.exists():
            return

        try:
            with path.open("r", encoding="utf-8") as f:
                payload = json.load(f)
        except (json.JSONDecodeError, OSError) as e:
            # Keep the last good in-memory registry: resetting it to {} made
            # every registered layout vanish on one transient read failure
            # (and the next persist then wrote the empty registry to disk).
            logger.warning(f"Failed to load metadata from {self.metadata_path}: {e}")
            return

        self.registry = payload if isinstance(payload, dict) else {}

    @contextmanager
    def _file_lock(self):
        """Exclusive inter-process lock. A generator-based context manager
        must yield exactly once: the previous version yielded again from its
        `except OSError`, so any OSError raised in the body (e.g. a failed
        persist) was swallowed into a "generator didn't stop after throw()"
        RuntimeError."""
        with open(self._lock_path, "a+") as f:
            locked = False
            if fcntl is not None:
                try:
                    fcntl.flock(f.fileno(), fcntl.LOCK_EX)
                    locked = True
                except OSError as e:
                    logger.warning(f"Could not acquire metadata file lock: {e}")
            try:
                yield
            finally:
                if locked:
                    try:
                        fcntl.flock(f.fileno(), fcntl.LOCK_UN)
                    except OSError:
                        pass

    def _persist_unlocked(self):
        """Persist without locking (caller must hold lock)."""
        path = Path(self.metadata_path)
        path.parent.mkdir(parents=True, exist_ok=True)

        temp_path = path.with_suffix(".tmp")
        try:
            with temp_path.open("w", encoding="utf-8") as tf:
                json.dump(self.registry, tf, indent=2, sort_keys=True)
            os.replace(temp_path, path)
        except OSError as e:
            logger.error(f"Failed to persist metadata to {self.metadata_path}: {e}")
            if temp_path.exists():
                temp_path.unlink(missing_ok=True)
            raise

    def register_layout(self, path: str, sort_key: str, size_bytes: int, io_benefit: float):
        """Records a new secondary sorted copy."""
        with self._file_lock():
            self._load_unlocked()
            self.registry[path] = {
                "sort_key": sort_key,
                "size_bytes": size_bytes,
                "io_benefit": io_benefit,
                "benefit_per_byte": io_benefit / size_bytes if size_bytes > 0 else 0,
            }
            self._persist_unlocked()

    def remove_layout(self, path: str):
        """Removes a layout from the registry during eviction."""
        with self._file_lock():
            self._load_unlocked()
            if path in self.registry:
                del self.registry[path]
                self._persist_unlocked()

    def get_all_layouts(self):
        with self._file_lock():
            self._load_unlocked()
            return dict(self.registry)

    def atomic_update(self, update_fn):
        """Atomically update the registry using a provided function."""
        with self._file_lock():
            self._load_unlocked()
            update_fn(self.registry)
            self._persist_unlocked()