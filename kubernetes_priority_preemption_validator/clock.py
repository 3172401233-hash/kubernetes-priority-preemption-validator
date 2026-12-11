"""Deterministic logical clock used by scenarios and convergence checks."""

from __future__ import annotations


class LogicalClock:
    """Millisecond clock that only advances when the scenario explicitly does so."""

    __slots__ = ("_now_ms",)

    def __init__(self, now_ms: int = 0) -> None:
        if now_ms < 0:
            raise ValueError("now_ms must be non-negative")
        self._now_ms = now_ms

    def now_ms(self) -> int:
        return self._now_ms

    def advance(self, delta_ms: int) -> int:
        if delta_ms < 0:
            raise ValueError("delta_ms must be non-negative")
        self._now_ms += delta_ms
        return self._now_ms

    def set(self, now_ms: int) -> int:
        if now_ms < self._now_ms:
            raise ValueError("logical clock cannot move backwards")
        self._now_ms = now_ms
        return self._now_ms
