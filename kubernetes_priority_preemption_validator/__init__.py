"""Deterministic Kubernetes priority-preemption race validator.

The package models multiple scheduler cycles, generation-fenced preemption
transactions, atomic victim ownership, rollback/reconciliation, node-cache
consistency and bounded memory.  It is a local executable model: it does not
contact a Kubernetes cluster or call the Kubernetes API.
"""

__version__ = "0.1.0"

from .errors import (
    CapacityExceeded,
    InvariantViolation,
    NoViableVictims,
    PreemptionConflict,
    PreemptionValidatorError,
    StaleSnapshotError,
    TransactionStateError,
)
from .models import (
    MemoryLimits,
    Pod,
    PodStatus,
    Resource,
    TxStatus,
)
from .coordinator import PreemptionCoordinator

__all__ = [
    "__version__",
    "CapacityExceeded",
    "InvariantViolation",
    "NoViableVictims",
    "NoViableNode",
    "Pod",
    "PodStatus",
    "PreemptionCoordinator",
    "PreemptionConflict",
    "PreemptionValidatorError",
    "Resource",
    "StaleSnapshotError",
    "TransactionStateError",
    "TxStatus",
    "MemoryLimits",
]
