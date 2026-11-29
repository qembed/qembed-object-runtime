# M4 Task acceptance suite (RUST-097)

## Acceptance target

This suite maps to M0 acceptance criterion **T-26: "Task and checkpoint survive restart"**.

The suite verifies the Task/checkpoint durability boundary against real PostgreSQL, not an in-memory repository or mock database.

## Cases

### Worker restart and restore from durable state

`m4_acceptance_task_and_checkpoint_survive_worker_restart`:

1. Creates a Task and attaches an Invocation.
2. Claims the Task and commits an immutable checkpoint under the live Task lease.
3. Closes the first worker-side PostgreSQL pool.
4. Creates a fresh pool, signed database context and `TaskRepository`, as a restarted worker would.
5. Reloads the Task projection and checkpoint history from PostgreSQL.
6. Expires the previous lease, reclaims the Task with a new worker identity and verifies that the new claim contains the exact committed checkpoint and cursor.

This tests worker/repository restart against the same durable PostgreSQL database. It is not a PostgreSQL backup/physical database restore test.

### Competing workers

`m4_acceptance_competing_workers_claim_one_task_exclusively` races two independently created PostgreSQL pools against one eligible Task. Exactly one worker may obtain the live Task lease; the other must receive no claim.

## CI release evidence

The normal workspace run includes both acceptance cases. The PostgreSQL harness then runs the focused M4 filter and writes:

- `target/test-evidence/m4-task-acceptance.log`
- `target/test-evidence/m4-task-acceptance-metadata.txt`

The metadata records T-26, the criterion, Rust commit, PostgreSQL and pgvector versions, test target and filter. CI uploads these files as the `m4-acceptance-evidence-postgres-*` artifact with 90-day retention.

## Scope and limits

- The restart case stops the first pool/repository boundary and reconstructs it from persisted PostgreSQL state; it does not claim to kill and respawn an operating-system process.
- The concurrency case uses independent pools/connections to exercise PostgreSQL lease exclusion.
- This suite verifies Task and Checkpoint durability. It does not claim exactly-once arbitrary external side effects; the RUST-096 handler/upstream idempotency contract still applies.
- Physical PostgreSQL backup/restore and production restore-runbook execution are outside the T-26 criterion tested here.
