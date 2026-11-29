# Task scheduler and worker lease (RUST-095)

## Responsibility split

A Task is the durable parent for a multi-step operation. An Invocation is one execution attempt attached to that Task. The scheduler owns the Task lease; the existing InvocationWorker continues to own the independent Invocation lease and provider lifecycle.

The Task lease is stored on `object_tasks` using `lease_owner`, `lease_until`, and `fencing_token`. `TaskWorker::claim_next` uses a tenant-scoped PostgreSQL candidate query with `FOR UPDATE SKIP LOCKED`, then atomically claims one eligible Task. Concurrent schedulers therefore claim different rows without waiting on each other's candidate locks. `claim_task` is also available when a specific Task ID is already known. A claim starts Pending/Waiting Tasks as Running. A Running Task can be reclaimed only after its previous lease expires. Reclaim advances the fencing token; a heartbeat cannot revive an expired lease.

## Worker contract

`TaskWorker::claim` returns a `ScheduledTask` containing:
- the persisted Task aggregate and optimistic version;
- the latest immutable Checkpoint, if one exists;
- the fencing token for the current Task lease;
- `next_step_index`, derived from the last committed Task-wide checkpoint (0 for a new Task, otherwise last step + 1).

The worker must resume from this returned cursor, not from an in-memory counter or an Invocation-local step number. After a successful checkpoint commit, `TaskWorker::record_checkpoint` advances the in-memory scheduled projection so the same lease can commit the next contiguous checkpoint.

Task checkpoint writes require all of: trusted tenant Scope, expected Task version, current lease owner, unexpired lease, matching fencing token, Running status, next sequence/step, and an attached child Invocation. The cursor and immutable history row commit atomically. A stale worker cannot write after lease expiry/reclaim even if it still holds an old Task object.

`TaskWorker::heartbeat` returns a lease-lost error when the lease has expired or ownership/fencing no longer matches. The worker must stop Task progress on that result.

## Relationship to InvocationWorker

Task and Invocation leases are independent:
- Task lease fences aggregate progress and checkpoint writes.
- Invocation lease fences one execution attempt, including provider I/O and Invocation lifecycle writes.
- The existing InvocationWorker remains responsible for provider calls and Invocation state.
- A Task claim does not itself create a new Invocation or make an external side effect exactly-once.

RUST-096 adds the durable step execution ledger and `TaskWorker::execute_step`. A Started marker is persisted before handler I/O; retries use the same Task/step idempotency key and immutable input hash. The Task cursor, immutable Checkpoint and Completed marker commit atomically. See [Task step idempotency and crash recovery](TASK_STEP_IDEMPOTENCY.md). This does not promise exactly-once external side effects: handlers must honor the key, and non-idempotent ambiguous outcomes require reconciliation.

## Verification

PostgreSQL integration coverage verifies:
- first worker claims a Pending Task and starts it;
- a competing worker cannot claim while the lease is live;
- a checkpoint is committed under the first lease;
- after lease expiry, another worker reclaims with a higher fencing token and receives the latest checkpoint/next step;
- the previous owner cannot heartbeat or write a checkpoint;
- the new owner can continue with the next contiguous step.
