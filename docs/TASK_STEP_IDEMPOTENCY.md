# Task step idempotency and crash recovery (RUST-096)

## Durable step identity

A step is identified by the parent Task ID and Task-wide step index, not by an Invocation. Its idempotency key is deterministic:

`qembed:task:<task-id>:step:<step-index>`

The input hash is persisted with the Started marker. A retry with a different input hash or key is rejected. The key remains stable when a Task resumes under a later child Invocation.

## Execution protocol

1. The worker owns a live Task lease and an attached Invocation lease.
2. Before invoking the handler, it commits a `Started` row in `task_step_executions`. This is a short database transaction; no external I/O occurs inside it.
3. The handler runs outside the SQL transaction and receives the stable idempotency key.
4. If the handler returns a result, the Store commits all of the following in one PostgreSQL transaction: Task cursor/version advance, immutable Checkpoint history, and the step row transition `Started -> Completed`.
5. A future resume reads the authoritative Task checkpoint cursor. Completed step indexes are behind the cursor and are not invoked again.

## Crash windows

| Crash point | Durable state | Resume behavior |
|---|---|---|
| Before Started commit | No step row | Start the step normally |
| After Started, before handler | Started + stable key/input hash | Retry handler with the same key |
| During handler / after external side effect but before completion commit | Started + stable key/input hash | Retry only if handler/upstream honors the same idempotency key; otherwise this is an ambiguous outcome and requires reconciliation outside this runner |
| During completion transaction | Transaction commits all or rolls back all | If committed, checkpoint/cursor and Completed are visible; if rolled back, row remains Started and retry uses same key |
| After completion commit, before worker observes success | Completed + immutable checkpoint + advanced cursor | Resume starts at the next step; completed handler is not invoked again |

## Safety limits

The ledger guarantees that a Completed Task step is durably recognized and cannot be executed again by the resume path. It does not provide exactly-once delivery for arbitrary external side effects. A handler passed to `TaskWorker::execute_step` must be idempotent for the supplied key. If the side-effect provider cannot guarantee idempotency, the caller must not blindly retry an ambiguous Started step; it needs a provider-specific reconciliation path.

Task and Invocation leases remain independent. The Task lease fences step ledger and checkpoint writes; the child Invocation lease fences its own execution attempt. Both must be live at the point where the caller performs side effects. No database transaction is held across handler I/O.
