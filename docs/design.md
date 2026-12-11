# Design and Traceability

This document explains the safety model and maps the task requirements to
executable checks.

## Problem model

The validator models several scheduler cycles that may read:

- a node capacity revision;
- a preemption-record generation;
- a scheduler cache revision;
- stale victim ownership.

A planner is a pure function of an immutable `ClusterSnapshot`. It may therefore
construct the same victim group from the same revision. The dangerous action is
not selection itself; it is committing selection and issuing termination without
a serialized generation/ownership fence.

## Transaction lifecycle

```text
Snapshot -> PreemptionPlan
         -> commit_plan (lock + revision + generation + victim ownership)
         -> CLAIMED
         -> request_termination / dispatch_terminations
         -> TERMINATING
         -> complete_termination (per victim)
         -> bind_preemptor
         -> SUCCEEDED

Any active state -> abort_transaction
                 -> ROLLED_BACK (no accepted termination)
                 -> FAILED      (accepted termination or partial dispatch)
```

`CLAIMED` means victims are atomically owned but their Pod objects remain
`RUNNING` until a termination request is accepted. The snapshot excludes claimed
victims from candidate selection and cache exclusion sets immediately.

`TERMINATING` means a termination request is durable in the model. The Pod moves
from `running_used` to `terminating_used`; it is never treated as free capacity.

When a victim terminates inside an active transaction, its demand moves into
`escrowed_release`. When the preemptor binds, the transaction's escrow and free
reservation are removed and the preemptor demand is added to `running_used` in
the same critical section.

## Accounting proof

For each node, the coordinator maintains four nonnegative counters:

```text
C   = capacity
R   = running Pod demand
T   = terminating Pod demand
E   = active transaction escrow from terminated victims
F   = active transaction reservation from previously free capacity
A   = C - R - T - E - F
```

A plan built against `A` computes:

```text
D = max(H - A, 0)                 # victim-backed deficit
F_new = H - D = min(H, A)         # free capacity reserved for H
```

The selected victim set releases `V >= D`. At commit, `F_new` is subtracted from
other schedulers' available view. While victims are running or terminating,
their demand remains in `R` or `T`; after termination it moves to `E`, so the
available total does not jump into a half-released state.

At bind:

```text
A_projected = A + E_txn + F_txn
            = A + V_txn + F_txn
A_after_bind = A_projected - H
             = A + (V_txn - D_txn) >= A >= 0
```

The implementation checks `A_projected.covers(H)` before mutating counters.
Excess victim release returns to the general available pool after binding.

On abort, the transaction's `E` and `F` counters are removed. Unaccepted claimed
victims are deleted from `victim_owners` and remain in `R`. Accepted
terminating victims remain in `T`; terminated victims of a failed transaction
do not create `E`, so their capacity returns directly to the general ledger.

## Cache reconciliation

Every attached `SchedulerCache` receives a full authoritative
`ClusterSnapshot` after each committed state transition. Its `NodeCache` stores
the same resource vector and the sorted `excluded_uids` set derived from:

```text
excluded_uids = terminating Pod UIDs ∪ actively claimed victim UIDs
```

`SchedulerCache.consistency_issues()` compares revision, all resource counters
and the exact exclusion set. The acceptance suite fails if any cache has a
missing node, stale UID or mismatched capacity.

## Concurrency

All coordinator mutations use one reentrant `threading.RLock`. Planner calls do
not mutate state and may run outside the lock. Real-thread stress uses a
barrier so all workers enter `commit_plan` concurrently. The first serialized
commit advances the revision and owns the generation/victims; all other plans
fail with `StaleSnapshotError` or a generation/ownership conflict.

The deterministic chaos suite additionally covers sequential stale plans,
random aborts, partial dispatch and delayed completion across 32 seeds.

## Memory bounds

Diagnostic history uses evicting rings; live queues use hard rejection where
appropriate; maps and sets use LRU/oldest eviction. Every cap is part of
`MemoryLimits` and appears in `memory_report()`. The acceptance boundary tests
construct tiny caps and verify lengths, rejection/eviction counters and
coordinator invariants.

## Requirement trace

| Task requirement | Implementation | Executable evidence |
| --- | --- | --- |
| One valid victim set/reservation per high Pod generation | `active_by_generation`, `commit_plan` | `test_generation_preemption.py`, primary check `one-valid-set-per-high-generation` |
| Two schedulers cannot share released capacity | revision check + `victim_owners` atomic claim | primary `stale-second-commit-rejected`, concurrency 192 attempts |
| Low Pod terminated by only one flow | unique `termination_txn_id`, idempotent termination | `test_each_victim_can_be_terminated_only_once`, legacy duplicate control |
| Terminating Pod not counted as schedulable | `terminating_used` and available formula | primary `termination-request-once-and-excluded` |
| Failed preemption fully restores resource view | `abort_transaction`, counter rollback, snapshot validation | partial/clean rollback checks, `validate_invariants` |
| No half-released capacity to other schedulers | escrow + free reservation + atomic bind/abort | chaos 32 seeds, invariant ledger counter reconciliation |
| Other node/cache cannot retain excluded Pods | `CacheRegistry.apply_snapshot` and consistency checks | `test_rollback_cache.py`, `cache-converges-after-success` |
| Switch convergence within 5 seconds | logical clock deadlines and real thread timing | primary 505 ms, partial 500 ms, stress ~89 ms |
| Normal throughput >= 80% baseline | deterministic SLO model and efficient O(1) ledger | `throughput-slo` ratio 0.9244 |
| P99 increase <= 15% | latency percentile model | `p99-latency-slo` ratio 1.0458 |
| Records/victim sets/node caches/waiting Pods bounded | `MemoryLimits`, bounded containers, memory report | `test_bounded.py`, `boundary.py`, `memory-structures-have-real-bounds` |
| Unaffected workloads keep scheduling | node-b/node-other scenarios | `unaffected-workloads-continue`, recovery checks |
| Dangerous behavior is reproducible | `legacy.py` negative control | `test_legacy_negative.py`, `legacy-negative-control` |

## What this validator is not

It is not a replacement for integration tests against a real
`kube-scheduler`, kube-apiserver or kubelet. It freezes the protocol ordering,
ledger invariants and SLO gates in a fast deterministic model so regressions
can be reproduced locally and reviewed before changing production scheduling
code.
