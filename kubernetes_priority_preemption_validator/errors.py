"""Exception types for the preemption validator."""

from __future__ import annotations

from typing import Any


class PreemptionValidatorError(Exception):
    """Base class for all modeled preemption protocol failures."""


class CapacityExceeded(PreemptionValidatorError):
    """A bounded in-memory structure reached its configured hard limit."""


class StaleSnapshotError(PreemptionValidatorError):
    """A plan was committed against a scheduler snapshot from an older revision."""

    def __init__(
        self,
        message: str,
        *,
        base_revision: int,
        current_revision: int,
        conflicts: list[str] | None = None,
    ) -> None:
        super().__init__(message)
        self.base_revision = base_revision
        self.current_revision = current_revision
        self.conflicts = list(conflicts or [])

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": self.__class__.__name__,
            "message": str(self),
            "base_revision": self.base_revision,
            "current_revision": self.current_revision,
            "conflicts": self.conflicts,
        }


class PreemptionConflict(PreemptionValidatorError):
    """A generation, victim, reservation or transaction conflict was detected."""

    def __init__(self, code: str, message: str, **evidence: Any) -> None:
        super().__init__(message)
        self.code = code
        self.evidence = evidence

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": self.__class__.__name__,
            "code": self.code,
            "message": str(self),
            "evidence": self.evidence,
        }


class NoViableVictims(PreemptionValidatorError):
    """No deterministic victim set can cover the preemptor's deficit."""


class NoViableNode(PreemptionValidatorError):
    """No node has enough currently schedulable capacity for a normal pod."""


class TransactionStateError(PreemptionValidatorError):
    """A transaction operation was requested in an invalid lifecycle state."""


class InvariantViolation(PreemptionValidatorError):
    """The authoritative resource or ownership ledger violated a safety invariant."""
