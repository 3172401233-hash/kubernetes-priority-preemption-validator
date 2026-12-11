"""Hard-capacity containers and conservative memory accounting."""

from __future__ import annotations

from collections import OrderedDict, deque
from typing import Any, Generic, Iterator, TypeVar

from .errors import CapacityExceeded

K = TypeVar("K")
V = TypeVar("V")
T = TypeVar("T")


def estimate_object_bytes(value: Any, *, default: int = 64) -> int:
    """Estimate owned bytes for JSON-like model data."""
    if value is None:
        return 0
    if isinstance(value, str):
        return len(value.encode("utf-8")) + 49
    if isinstance(value, (bytes, bytearray)):
        return len(value) + 33
    if isinstance(value, int):
        return 28
    if isinstance(value, float):
        return 24
    if isinstance(value, (list, tuple, set, frozenset)):
        return sum(estimate_object_bytes(item, default=default) for item in value) + 56
    if isinstance(value, dict):
        return (
            sum(estimate_object_bytes(key, default=default) for key in value)
            + sum(estimate_object_bytes(item, default=default) for item in value.values())
            + 64
        )
    size_method = getattr(value, "memory_size", None)
    if callable(size_method):
        try:
            return int(size_method())
        except Exception:
            return default
    return default


class BoundedRing(Generic[T]):
    """FIFO ring with a strict entry cap and optional estimated byte cap."""

    def __init__(self, capacity: int, *, max_bytes: int | None = None) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.capacity = capacity
        self.max_bytes = max_bytes
        self._items: deque[T] = deque(maxlen=capacity)
        self.bytes_used = 0
        self.total_added = 0
        self.evicted = 0

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[T]:
        return iter(self._items)

    def append(self, item: T) -> None:
        size = estimate_object_bytes(item)
        if self.max_bytes is not None:
            while self._items and self.bytes_used + size > self.max_bytes:
                old = self._items[0]
                self.bytes_used -= estimate_object_bytes(old)
                self._items.popleft()
                self.evicted += 1
            if size > self.max_bytes:
                raise CapacityExceeded(
                    f"single record exceeds byte budget: size={size} max={self.max_bytes}"
                )
        if len(self._items) >= self.capacity:
            old = self._items[0]
            self.bytes_used -= estimate_object_bytes(old)
            self._items.popleft()
            self.evicted += 1
        self._items.append(item)
        self.bytes_used += size
        self.total_added += 1

    def snapshot(self) -> list[T]:
        return list(self._items)

    def clear(self) -> None:
        self._items.clear()
        self.bytes_used = 0


class BoundedQueue(Generic[T]):
    """FIFO queue that rejects insertion once its hard entry cap is reached."""

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.capacity = capacity
        self._items: deque[T] = deque()
        self.total_added = 0
        self.rejected = 0

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[T]:
        return iter(self._items)

    def append(self, item: T) -> None:
        if len(self._items) >= self.capacity:
            self.rejected += 1
            raise CapacityExceeded(f"bounded queue is full: capacity={self.capacity}")
        self._items.append(item)
        self.total_added += 1

    def popleft(self) -> T:
        return self._items.popleft()

    def snapshot(self) -> list[T]:
        return list(self._items)


class BoundedSet(Generic[T]):
    """Insertion-ordered set with a hard cap and oldest-entry eviction."""

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.capacity = capacity
        self._data: dict[T, None] = {}
        self.total_added = 0
        self.evicted = 0

    def __len__(self) -> int:
        return len(self._data)

    def __contains__(self, item: object) -> bool:
        return item in self._data

    def __iter__(self) -> Iterator[T]:
        return iter(self._data)

    def add(self, item: T) -> None:
        if item in self._data:
            self._data.move_to_end(item) if hasattr(self._data, "move_to_end") else None
            return
        if len(self._data) >= self.capacity:
            oldest = next(iter(self._data))
            del self._data[oldest]
            self.evicted += 1
        self._data[item] = None
        self.total_added += 1

    def remove(self, item: T) -> None:
        del self._data[item]

    def discard(self, item: T) -> None:
        self._data.pop(item, None)

    def clear(self) -> None:
        self._data.clear()

    def snapshot(self) -> list[T]:
        return list(self._data)


class BoundedLRUMap(Generic[K, V]):
    """LRU map with a strict entry cap; oldest entries are evicted."""

    def __init__(self, capacity: int) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.capacity = capacity
        self._data: OrderedDict[K, V] = OrderedDict()
        self.total_added = 0
        self.evicted = 0

    def __len__(self) -> int:
        return len(self._data)

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __iter__(self) -> Iterator[K]:
        return iter(self._data)

    def __getitem__(self, key: K) -> V:
        value = self._data[key]
        return value

    def __setitem__(self, key: K, value: V) -> None:
        if key in self._data:
            self._data[key] = value
            self._data.move_to_end(key)
            return
        if len(self._data) >= self.capacity:
            oldest = next(iter(self._data))
            del self._data[oldest]
            self.evicted += 1
        self._data[key] = value
        self.total_added += 1

    def __delitem__(self, key: K) -> None:
        del self._data[key]

    def get(self, key: K, default: V | None = None) -> V | None:
        return self._data.get(key, default)

    def keys(self) -> Any:
        return self._data.keys()

    def values(self) -> Any:
        return self._data.values()

    def items(self) -> Any:
        return self._data.items()

    def snapshot(self) -> dict[K, V]:
        return dict(self._data)

    def clear(self) -> None:
        self._data.clear()
