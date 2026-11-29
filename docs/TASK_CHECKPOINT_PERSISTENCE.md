# Task and Checkpoint persistence (RUST-094)

**Status:** RUST-094 persistence and RUST-095 scheduler/lease implementation complete
**Contract:** docs/TASK_CHECKPOINT_DOMAIN_CONTRACT.md
**Canonical SQL:** qembed/qembed-sql, Task/Checkpoint extension to the clean-install schema.

## Physical model

- object_tasks is the Task parent row. It stores lifecycle status, optimistic version, and the latest checkpoint projection/cursor.
- task_invocations records the append-only parent-child relationship. A Task may have multiple Invocation attempts. Composite tenant/Object foreign keys prevent cross-tenant and cross-Object attachment.
- task_checkpoints stores immutable checkpoint history, uniquely ordered by Task sequence and step index. Its composite foreign key requires an existing Task-Invocation attachment.
- The Task lifecycle and checkpoint cursor are guarded in PostgreSQL. A deferred commit-time constraint requires every cursor advance to have its matching immutable history row. Checkpoint history and Invocation attachments cannot be updated or deleted by the runtime role.

## Repository operations

TaskRepository requires a trusted Scope and explicit Object ID on every operation:

- create only an empty Pending Task;
- load Task and attached Invocation IDs from one row-lock-consistent transaction;
- transition status only through the domain transition matrix and an expected-version CAS;
- attach an Invocation once, only when it belongs to the same tenant and Object, advancing Task version in the same transaction;
- commit a checkpoint only when Task is Running, expected version matches, the Invocation is attached, and sequence/step are exactly next; cursor update and immutable history insert commit atomically;
- read checkpoint history in sequence order.

A stale version or nonmatching next cursor returns a conflict (false) rather than pretending the write succeeded. Database errors roll back the complete operation.

## Concurrency and security

Task version/CAS serializes aggregate changes. Invocation lease/fencing remains an independent execution-ownership boundary; Task persistence does not claim or renew Invocation leases and does not replace their fencing checks.

Every repository method uses the signed Principal transaction supplied by PgContext. The Task and child tables use ENABLE + FORCE RLS with tenant-local policy. Composite foreign keys additionally bind each child Invocation to the Task's tenant and Object. The runtime role may read/insert attachment and checkpoint history but cannot rewrite or delete it.

## Verification scope

Rust PostgreSQL integration tests cover create/load, multiple Invocation children, duplicate attachment, stale CAS, valid and invalid Task transitions, checkpoint progression across Invocation boundaries, unattached Invocation rejection, immutable history reads, tenant isolation, and rollback after a failed parent insert.

The canonical SQL smoke suite adds direct database assertions for Task lifecycle/cursor guards, immutable attachment/checkpoint history, and tenant RLS. T-26's full restart/recovery acceptance remains assigned to later scheduler/resume work; these repository tests do not claim crash-recovery completion.

## Scheduler and worker ownership (RUST-095)

The scheduler/worker boundary is documented in [TASK_SCHEDULER_WORKER.md](TASK_SCHEDULER_WORKER.md). Task scheduling uses tenant-scoped PostgreSQL candidate selection with SKIP LOCKED. Task lease owner, expiry and fencing token are independent of each child Invocation's execution lease.

A claimed Task exposes its latest immutable Checkpoint and Task-wide next step index. Heartbeat and checkpoint commit are fenced by the exact Task identity, owner, live lease, fencing token and expected Task version. RUST-096 owns step-level idempotent resume and crash recovery; this persistence/scheduler layer does not claim those behaviors are complete.
