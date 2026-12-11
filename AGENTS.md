# AGENTS.md

This repository is a standard-library-only Python executable validator for
Kubernetes priority-preemption race conditions. It is a local deterministic
model; it must not contact a Kubernetes cluster or call real Kubernetes APIs.

## Commands

- Run the full check pipeline: `./run_checks.sh`
- Run unit tests: `python3 -m unittest discover -s tests -p 'test_*.py' -v`
- Run strict acceptance:
  `python3 -m kubernetes_priority_preemption_validator acceptance --strict`
- Run a fast profile:
  `python3 -m kubernetes_priority_preemption_validator acceptance --quick`
- Run deterministic demo:
  `python3 -m kubernetes_priority_preemption_validator demo`

## Implementation invariants

- Every preemption commit is serialized by `PreemptionCoordinator._lock`.
- A valid victim set and reservation are keyed by
  `(preemptor_uid, preemptor_generation)`; a new generation requires an
  explicit generation advance after the old transaction is terminal.
- Victim ownership is atomic: a running victim can be claimed by at most one
  transaction, and a terminating pod has one termination flow.
- Terminating pods remain in `terminating_used` and are excluded from
  `available`; terminated releases are held in escrow until the preemptor is
  bound or the transaction is aborted.
- Committed free-capacity reservations are deducted immediately so other
  schedulers cannot consume capacity needed by the preemptor.
- Rollback clears transaction claims and reservations, then synchronizes all
  attached scheduler caches from the authoritative snapshot. Accepted
  termination intents are not resurrected; their pod remains terminating and
  resource accounting stays consistent.
- All record, victim-set, transaction, cache-event, waiting-pod and cache
  exclusion structures use explicit capacities. Add new long-lived state to a
  bounded container and report it in `memory_report()`.

## Code style

- Keep the package dependency-free and compatible with Python 3.10+.
- Use deterministic ordering and IDs where reproducible reports matter.
- Add or update `tests/` for every state-machine or SLO change.
- Do not add third-party dependencies unless the task explicitly requires them.
