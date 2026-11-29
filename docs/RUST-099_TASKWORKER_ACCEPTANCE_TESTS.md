# RUST-099 — TaskWorker execution-path and step-commit atomicity tests

**Status:** completed
**Milestone:** M4 acceptance evidence follow-up
**Parent review:** [RUST-098 M4 release-gap review](RUST-098_M4_RELEASE_GAP_REVIEW.md)

## 1. Purpose

Close the first two evidence gaps identified by RUST-098 without broadening the Task/Checkpoint product contract or introducing new runtime behavior:

- **G-01:** exercise the public runtime orchestration path, `TaskWorker::execute_step`, rather than testing only `TaskRepository` methods.
- **G-02:** inject a deterministic PostgreSQL failure during `complete_step` and verify that its multi-row state change is atomic.

These are acceptance-test tasks. A test failure may reveal a defect that needs a narrowly scoped implementation fix, but this task must not redesign Task, Invocation, lease, checkpoint, or external idempotency contracts.

## 2. Source baseline and constraints

The findings and required assertions are taken from RUST-098, based on the reviewed Task/Checkpoint contracts and implementation. In particular:

- A Task is the durable parent across Invocation attempts.
- Step execution is protected by both the Task lease/fencing proof and the independent Invocation lease/fencing proof.
- The durable Started marker precedes handler I/O.
- The deterministic Task/step idempotency key and immutable input hash are reused on retry.
- Cursor advancement, immutable Checkpoint history insertion, and Started → Completed ledger transition are committed atomically.
- This contract does not promise exactly-once arbitrary external side effects. The handler/upstream must honor the stable idempotency key where applicable.

Do not infer requirements from the unavailable M0 v2.2 source. Do not change the canonical PostgreSQL compatibility matrix or claim PG15/16 evidence as part of this task; that is G-03 and remains separate.

## 3. Scope A — G-01: runtime orchestration acceptance

Add focused tests that invoke `TaskWorker::execute_step` using the real Task persistence implementation and PostgreSQL-backed state where required. Test doubles may be used for the step handler and controllable failure/lease timing, but must not replace the Store/transaction boundary under test.

Required assertions:

1. **Stable key forwarding:** the handler receives the deterministic Task/step idempotency key supplied by the runtime/ledger contract.
2. **Retry identity:** after a Started-but-uncompleted attempt, a retry (including a new Invocation attempt where supported by the existing contract) receives the same idempotency key and the same input identity; changed input remains rejected by the existing immutable input-hash guard.
3. **AlreadyCompleted suppression:** when the Store reports the step already completed, the worker returns the persisted result/checkpoint and does not invoke the handler.
4. **Task lease loss:** independently expire/reclaim or otherwise invalidate the Task lease proof before completion; stale execution must not commit the step or advance the worker's in-memory cursor.
5. **Invocation lease loss:** independently invalidate the Invocation lease proof before completion; stale execution must not commit the step or advance the worker's in-memory cursor.
6. **Handler error recovery:** a handler error must not mark the step Completed or advance the cursor; the durable Started state remains recoverable according to the existing contract.

Tests must assert observable handler call counts/arguments and persisted state, not only that methods return a particular enum.

## 4. Scope B — G-02: PostgreSQL rollback acceptance

Add a deterministic, test-only database fault injection inside the `complete_step` transaction, after at least one of the Task cursor, Checkpoint history, or step-ledger writes has been attempted and before the transaction commits.

After the injected failure, verify from a fresh transaction/connection that all relevant state remains at its pre-call values:

- Task cursor and version;
- immutable Checkpoint history (no partial/new checkpoint);
- step ledger state (the Started row remains Started; it is not Completed).

The test must exercise real PostgreSQL transaction semantics and the actual repository implementation. The injection must be isolated to the test and must not add a production fault switch, migration behavior, or runtime configuration. Prefer a narrowly scoped temporary/test trigger or equivalent deterministic database mechanism; document the exact injection point.

## 5. Out of scope

- G-03 / adding PostgreSQL 15 and 16 to CI or revising the canonical compatibility matrix.
- Provider-specific reconciliation, broker/scheduler deployment, production runbooks, backup/restore certification, or OS-level process-kill testing.
- A generic exactly-once guarantee for external effects.
- New Task/Checkpoint domain requirements or schema redesign.
- Reconstructing unavailable M0 v2.2 requirements.

## 6. Definition of Done

- [ ] Runtime tests call the actual `TaskWorker::execute_step` path.
- [ ] All six G-01 assertions above are covered, including independent Task-lease and Invocation-lease loss cases.
- [ ] G-02 uses deterministic test-only PostgreSQL failure injection within the real `complete_step` transaction.
- [ ] Rollback assertions verify Task cursor/version, Checkpoint history, and step ledger from a fresh transaction.
- [ ] Relevant unit and PostgreSQL integration tests pass; no test substitutes a mock repository for the database boundary.
- [ ] `cargo fmt --check`, Clippy, workspace checks and applicable CI gates pass.
- [ ] Any discovered implementation defect is fixed minimally and documented; no unrelated behavior or contract is changed.
- [ ] RUST-098 gap report and roadmap are updated with test names, PR/commit, CI run and exact evidence.
- [ ] G-01 and G-02 are marked closed only after CI evidence is green.

## 7. Evidence and results

**PR:** [#178 — RUST-099 TaskWorker execution and atomic step completion](https://github.com/qembed/qembed-object-runtime/pull/178)  
**Verified CI:** [run #46296741724](https://github.com/qembed/qembed-object-runtime/actions/runs/46296741724)  
**Result:** 468 tests passed, 0 failed, 8 skipped. Rust formatting, workspace checks, Clippy, architecture-boundary check, SQLx metadata/offline checks, security compile-fail tests, and Tool Enablement Gate succeeded. PostgreSQL integration environment: PostgreSQL 19 / pgvector 0.8.7.

G-01 tests:
- `task_worker_retries_started_handler_with_same_key_across_invocations` — real PostgreSQL-backed `TaskWorker` and `TaskRepository`; a handler interruption leaves Started recoverable, and a second Invocation receives the same stable key/input identity.
- `task_worker_resume_does_not_reinvoke_a_completed_step` — committed cursor resumes at the next step; step 0 handler is not invoked again.
- `task_worker_does_not_advance_after_task_lease_loss` and `task_worker_does_not_advance_after_invocation_lease_loss` — independent lease expiry during handler execution prevents completion and preserves the in-memory cursor.
- `already_completed_step_never_invokes_the_handler` — runtime unit test exercises the defensive AlreadyCompleted branch using a minimal Store stub. It does not replace PostgreSQL coverage; actual persistence/resume and transaction behavior are tested with `TaskRepository` in the API/store integration tests.

G-02 test:
- `task_repository_complete_step_rolls_back_cursor_checkpoint_and_ledger_on_database_failure` — a test-only PostgreSQL trigger, scoped to the fixture tenant and Task, raises on Checkpoint INSERT after the cursor UPDATE. Fresh repository transactions confirm unchanged Task version/cursor, no Checkpoint history row, and a Started ledger row. The trigger/function are removed by the test.

**Gap status:** G-01 and G-02 are closed by this evidence. G-03 (PostgreSQL 15/16 compatibility matrix) remains separate and open.

## 8. Expected outcome

RUST-099 provides direct evidence for the runtime orchestration boundary and atomic rollback of step completion on the currently configured PostgreSQL CI version. It does not close G-03 and does not certify the full canonical PostgreSQL matrix.
