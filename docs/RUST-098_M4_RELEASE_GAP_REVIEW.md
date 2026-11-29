# M4 release-gap review (RUST-098)

**Review status:** complete  
**Reviewed Rust repository revision:** `b4b967bb27a1aaef2554f8bcbf67380b989493b9` (main, after RUST-098 charter merge)  
**Review date:** 2026-11-29  
**Scope:** RUST-093…RUST-097 Task/Checkpoint work and canonical acceptance criterion T-26

## 1. Executive conclusion

**T-26 is demonstrated on the tested PostgreSQL 19 environment. The broader M4 Task/Checkpoint implementation is substantially covered, but the evidence is not sufficient to call the whole M4 contract fully release-certified.**

Two evidence gaps remain:

1. **Runtime orchestration is not directly tested.** PostgreSQL tests exercise `TaskRepository::begin_step` / `complete_step` and their persisted outcomes, but there is no test invoking `TaskWorker::execute_step` itself. Consequently, the tests do not prove that the runtime handler is skipped on `AlreadyCompleted`, receives the stable key on retry, or leaves the in-memory cursor unchanged when completion loses its lease.
2. **The canonical PostgreSQL compatibility matrix is not met by this Rust CI workflow.** The canonical acceptance plan specifies PostgreSQL 15 and 16, while the current Rust CI matrix contains only PostgreSQL 19. T-26 has passing evidence on PostgreSQL 19, not on the full canonical matrix. Unless the project explicitly revises that matrix, cross-version acceptance evidence remains outstanding.

These are **test/evidence gaps**, not evidence of a demonstrated production defect. The first should be closed with focused runtime-level PostgreSQL tests. The second requires either adding the missing versions to CI or explicitly updating the authoritative compatibility requirement.

No additional feature implementation is recommended by this review. The follow-up work should first strengthen evidence for the existing contract.

## 2. Source baseline and method

Reviewed:

- `ROADMAP_RUST_v1.md`, RUST-093…RUST-097 and current Rust toolchain/CI policy.
- `docs/TASK_CHECKPOINT_DOMAIN_CONTRACT.md`
- `docs/TASK_CHECKPOINT_PERSISTENCE.md`
- `docs/TASK_SCHEDULER_WORKER.md`
- `docs/TASK_STEP_IDEMPOTENCY.md`
- `docs/RUST-097_M4_ACCEPTANCE_SUITE.md`
- `crates/qembed-domain/src/task.rs`, `task_lease.rs`, `task_step.rs`
- `crates/qembed-runtime/src/task_worker.rs`
- `crates/qembed-store/src/task_repository.rs`
- `crates/qembed-store/tests/task_repository.rs`
- Rust SQLx migrations for RUST-094 and RUST-096.
- Canonical SQL acceptance plan `qembed/qembed-sql/acceptance_T-01_to_T-64.md`, especially T-26 and its compatibility matrix.
- CI workflow and completed GitHub Actions runs/artifacts linked below.

Method: inspected assertions and database boundaries rather than relying on test names; checked CI check-runs and the RUST-097 evidence artifact. The RUST-093 Task/Checkpoint contract is an explicitly approved new project clarification. The unavailable M0 v2.2 source was not reconstructed and no new requirement is attributed to it.

## 3. Coverage matrix

| Guarantee / criterion | Authoritative source | Implementation boundary | Test and evidence | Coverage | Severity / conclusion |
|---|---|---|---|---|---|
| Task is a long-lived parent of multiple distinct Invocation attempts | RUST-093 domain contract | `Task`, `task_invocations`, TaskRepository | Domain `task_can_have_multiple_distinct_invocations`; PostgreSQL `task_repository_persists_parentage_checkpoints_and_cas_transitions` checks two attached Invocations and duplicate rejection. [PR #169](https://github.com/qembed/qembed-object-runtime/pull/169), [CI #46266004308](https://github.com/qembed/qembed-object-runtime/actions/runs/46266004308) | covered | Contract and persisted relationship are tested. |
| Task lifecycle transition matrix; terminal Tasks cannot reopen or accept children/checkpoints | RUST-093 contract | Domain state machine + PostgreSQL trigger/repository | Domain `task_transition_matrix_matches_contract`, `terminal_task_cannot_be_reopened_or_receive_invocations`; PostgreSQL repository test rejects invalid transition and child attachment after Completed. RUST-094 migration `object_tasks_guard` independently enforces transitions. [PR #169](https://github.com/qembed/qembed-object-runtime/pull/169) | covered | Domain and database boundaries agree. |
| Checkpoint sequence/step is contiguous, immutable, Task-wide, and continues across Invocation boundaries | RUST-093 contract; RUST-094 persistence doc | Domain cursor + TaskRepository transaction + SQL constraints/triggers | Domain `checkpoint_progress_continues_across_invocations_without_repeating_steps`, `checkpoint_rejects_repeated_or_skipped_sequence_and_step`; PostgreSQL `task_repository_persists_parentage_checkpoints_and_cas_transitions`; canonical SQL PRs [#98](https://github.com/qembed/qembed-sql/pull/98) and [#100](https://github.com/qembed/qembed-sql/pull/100) | covered | History is append-only; DB deferred constraint trigger requires a matching history row for cursor advancement. |
| Tenant/Object isolation, CAS, failed create rollback, attachment ownership | RUST-094 persistence contract | Signed tenant transaction, composite FK, RLS, expected-version CAS | PostgreSQL `task_repository_rejects_tenant_mismatch_and_rolls_back_failed_creation`; cross-tenant load returns no Task; stale attachment/CAS conflict in repository test; RUST-094 canonical SQL schema and RLS evidence [SQL PR #98](https://github.com/qembed/qembed-sql/pull/98) | covered | Real PostgreSQL, not a mock repository. |
| Task lease exclusivity, expiry/reclaim, fencing increment, stale owner rejection, checkpoint cursor resume | RUST-095 worker contract | PostgreSQL TaskLeaseStore; `FOR UPDATE SKIP LOCKED` for scheduler selection | `task_claim_serializes_workers_and_reclaims_from_latest_checkpoint`; `task_scheduler_claims_distinct_eligible_tasks` uses concurrent `tokio::join!`; RUST-097 adds independent pools racing for one Task. [PR #170](https://github.com/qembed/qembed-object-runtime/pull/170), [CI #46267610608](https://github.com/qembed/qembed-object-runtime/actions/runs/46267610608) | covered | Includes live-lease exclusion, higher fencing token on reclaim, and stale owner denial. |
| Task and Invocation leases are independent; both are required for step completion | RUST-096 contract | `TaskStepLease` and `complete_step` SQL predicate | `task_step_ledger_retries_started_work_with_same_key_and_skips_completed_steps` expires the Invocation lease and proves completion is rejected; Task stale fencing is separately exercised by RUST-095 checkpoint/heartbeat tests. [PR #172](https://github.com/qembed/qembed-object-runtime/pull/172), [CI #46289957134](https://github.com/qembed/qembed-object-runtime/actions/runs/46289957134) | partially covered | Both predicates are present in the Store query, but the step-completion test does not separately expire/reclaim the Task lease and attempt completion with its stale Task proof. Add this case to the focused follow-up suite. |
| Durable Started marker precedes handler I/O; retries preserve key/input hash across Invocation attempts | RUST-096 `TASK_STEP_IDEMPOTENCY.md` | `task_step_executions`, `begin_step`, `TaskStepIdentity` | PostgreSQL `task_step_ledger_retries_started_work_with_same_key_and_skips_completed_steps` checks stable key across a second Invocation and rejects changed input hash. RUST-096 SQL migration enforces immutable identity and Started → Completed transition. [SQL PR #101](https://github.com/qembed/qembed-sql/pull/101) | covered at Store boundary | Durable ledger semantics are tested directly against PostgreSQL. |
| Completed step is not executed again; next resume advances to next step | RUST-096 contract | `begin_step` AlreadyCompleted result + `TaskWorker::execute_step` branch | Store test verifies `AlreadyCompleted`, returns the stored checkpoint/result, and allows step 1. However, no test invokes `TaskWorker::execute_step`; `crates/qembed-runtime/src/task_worker.rs` has no test module. | partially covered | Confirmed runtime-level acceptance gap: the repository behavior is proven, but handler suppression and key forwarding through the public worker orchestration are not. Medium priority. |
| Handler error / ambiguous Started outcome remains recoverable; arbitrary external effects are not falsely treated as exactly-once | RUST-096 safety limits | Runtime handler boundary + durable Started row | Store-level test simulates a crash after Started and an external side effect, then verifies same key on retry. No provider is selected; no provider-specific reconciliation path exists. [PR #172](https://github.com/qembed/qembed-object-runtime/pull/172) | partially covered / deferred | Runtime handler-error orchestration is part of the runtime test gap. Provider-specific reconciliation is deferred until a provider contract is selected; no generic exactly-once claim is made. |
| Cursor + immutable Checkpoint + Completed marker commit atomically | RUST-096 protocol; RUST-094 SQL guard | One PostgreSQL transaction in `complete_step`; deferred cursor/history constraint | Implementation updates cursor, inserts checkpoint, updates step row, then commits one transaction. The SQL deferred constraint guards the cursor/history relationship. Existing tests verify successful completion and persisted result. No explicit fault injection between these statements asserts that a mid-transaction failure rolls all three writes back. | partially covered | Medium/low evidence gap. Add a deterministic DB failure injection and assert cursor/history/ledger remain mutually consistent after rollback. |
| T-26: Task and checkpoint survive worker restart | Canonical M0 v2.3.3 acceptance plan; RUST-097 suite | Real PostgreSQL + new pool/signed context/TaskRepository + lease reclaim | `m4_acceptance_task_and_checkpoint_survive_worker_restart`: closes old pool, creates a fresh pool/context/repository, reloads Task and immutable history, expires/reclaims lease, checks exact checkpoint/cursor and increased fencing token. [RUST-097 PR #174](https://github.com/qembed/qembed-object-runtime/pull/174), [CI #46290622680](https://github.com/qembed/qembed-object-runtime/actions/runs/46290622680), artifact [m4-acceptance-evidence-postgres-19](https://github.com/qembed/qembed-object-runtime/actions/runs/46290622680) (2/2 focused tests passed; PostgreSQL 19.0, pgvector 0.8.7). | covered on PostgreSQL 19 | This is a valid worker/repository restart test against the same durable PostgreSQL instance. It is not physical DB backup/restore or OS-level process-kill evidence. |
| T-26: competing workers cannot both own one Task lease | T-26 acceptance extension; RUST-097 suite | Independent PostgreSQL pools and TaskRepository claim | `m4_acceptance_competing_workers_claim_one_task_exclusively` races two independent pools and asserts exactly one claim. Same focused artifact/run as above (2/2 passed). | covered on PostgreSQL 19 | Actual database concurrency boundary is exercised. |
| T-26 / canonical PostgreSQL compatibility matrix | Canonical SQL acceptance plan: PostgreSQL 15.x and 16.x require CI evidence; current Rust CI workflow matrix | Rust PostgreSQL integration harness | Current `.github/workflows/ci.yml` sets `matrix.postgres: ["19"]`; RUST-097 artifact records PostgreSQL 19.0 only. No PG15/16 T-26 run is present in this repository evidence. | not covered | Medium release-evidence gap against the published matrix. Either add PG15/16 to the Rust test matrix or explicitly revise the canonical compatibility requirement before claiming matrix-wide M4 acceptance. |

## 4. Confirmed M4 acceptance/evidence gaps

### G-01 — Exercise the runtime TaskWorker orchestration

**Finding:** The PostgreSQL step-ledger test calls Store methods directly. It does not call `TaskWorker::execute_step`. The runtime source contains the orchestration path but no unit/integration test module.

**Missing assertions:**
- the handler receives the deterministic Task/step idempotency key;
- a retry after an ambiguous Started outcome receives the same key and input;
- `AlreadyCompleted` returns the persisted result without invoking the handler;
- a lost Task or Invocation lease prevents completion and does not advance the worker's in-memory cursor;
- a handler error leaves the durable step recoverable rather than falsely completed.

**Smallest justified follow-up:** add focused PostgreSQL-backed runtime tests for `TaskWorker::execute_step`, reusing `TaskRepository` as the Store. Include handler call counters and explicit Task-lease expiry as well as the existing Invocation-lease expiry case.

**Severity:** Medium. This is an untested public orchestration boundary for a documented RUST-096 guarantee, not evidence that the current implementation is defective.

### G-02 — Verify rollback during step completion

**Finding:** `complete_step` is implemented as one transaction and the schema has a deferred cursor/history constraint. Successful completion is tested, but the test suite does not inject a failure after the Task cursor update and before the checkpoint/ledger writes have all completed.

**Smallest justified follow-up:** add a deterministic PostgreSQL fault injection (for example, a test-only trigger that rejects the checkpoint or ledger update), then assert that Task cursor/version, immutable checkpoint history, and step ledger all remain at the pre-commit state.

**Severity:** Low/Medium. Transactional atomicity is implemented structurally; this test would verify the documented crash/rollback window at the actual database boundary.

### G-03 — Run T-26 against the canonical PostgreSQL matrix

**Finding:** The canonical acceptance plan calls for PostgreSQL 15 and 16 CI evidence, but this Rust repository's CI matrix currently runs PostgreSQL 19 only. RUST-097's evidence artifact confirms PostgreSQL 19.0 / pgvector 0.8.7.

**Smallest justified follow-up:** either extend the Rust PostgreSQL CI matrix to 15 and 16 and publish the focused T-26 evidence per version, or update the authoritative acceptance/compatibility plan through an approved decision if the supported matrix has changed.

**Severity:** Medium for a matrix-wide release claim. T-26 behavior itself is covered on PostgreSQL 19; do not describe it as verified on PG15/16.

## 5. Operational improvements — not M4 blockers on current evidence

- Physical PostgreSQL backup/restore and production restore-runbook certification. RUST-097 explicitly limits its claim to a fresh worker-side pool/repository against the same database; T-26 does not claim physical restore.
- OS-level process termination/restart. The current restart test reconstructs the worker-side persistence boundary, not an operating-system process.
- A deployable scheduler/worker process mode, broker queue integration, production autoscaling, metrics, alerting, and SLOs. RUST-095 explicitly establishes the lease/store boundary without claiming a scheduler process or broker-specific integration.
- Full T-01…T-64 certification and the entire compatibility matrix are broader project acceptance work, not all M4 Task/Checkpoint criteria. The PG15/16 omission for T-26 itself is separately recorded as G-03 because the canonical matrix applies.
- Production operational procedures for lease duration, stuck Started-step monitoring, and retention/cleanup of Task history. No authoritative M4 acceptance criterion requiring these procedures was found in the reviewed baseline.

These may be valuable production-readiness work, but must be planned separately and not silently promoted to M4 blockers.

## 6. Deferred / decision-dependent items

- **Provider-specific reconciliation for ambiguous external side effects:** no provider contract has been selected. The existing contract requires upstream idempotency using the stable key or a provider-specific reconciliation path; it does not guarantee exactly-once arbitrary external effects.
- **Task scheduler deployment and broker integration:** RUST-095 deliberately leaves process topology and broker integration outside the Task lease contract. Requires a separate architecture/scheduling decision.
- **PostgreSQL support matrix changes:** if PG15/16 are no longer supported, update the canonical acceptance plan explicitly rather than treating a PG19-only CI workflow as equivalent evidence.

## 7. CI and source evidence

| Work | PR / merged commit | Verified CI |
|---|---|---|
| RUST-094 persistence | [PR #169](https://github.com/qembed/qembed-object-runtime/pull/169), `9a38931d08ca4276e904c225b9732a122ba84b00` | [Run #46266004308](https://github.com/qembed/qembed-object-runtime/actions/runs/46266004308) — all four checks succeeded |
| RUST-095 scheduler/lease | [PR #170](https://github.com/qembed/qembed-object-runtime/pull/170), `a9b8d212bc28387c5f43619002d86466f6815ef5` | [Run #46267610608](https://github.com/qembed/qembed-object-runtime/actions/runs/46267610608) — all four checks succeeded |
| RUST-096 idempotent resume | [PR #172](https://github.com/qembed/qembed-object-runtime/pull/172), `4dc77210adad84d80c4941c6f9441973152e41fc` | [Run #46289957134](https://github.com/qembed/qembed-object-runtime/actions/runs/46289957134) — all four checks succeeded |
| RUST-097 T-26 acceptance | [PR #174](https://github.com/qembed/qembed-object-runtime/pull/174), `4b382506a2c9654a6844b987836be7fa021a1b8b` | [Run #46290622680](https://github.com/qembed/qembed-object-runtime/actions/runs/46290622680) — all four checks succeeded; focused artifact contains 2/2 passed |
| RUST-098 review charter | [PR #175](https://github.com/qembed/qembed-object-runtime/pull/175), `b4b967bb27a1aaef2554f8bcbf67380b989493b9` | [Run #46293569861](https://github.com/qembed/qembed-object-runtime/actions/runs/46293569861) — documentation-only CI succeeded |

The RUST-097 focused artifact is `m4-acceptance-evidence-postgres-19`, artifact ID `15321703370`, retained through 2027-02-27. It contains the focused test log and environment metadata. The recorded result is 2 tests passed, 0 failed; PostgreSQL 19.0 and pgvector 0.8.7.

## 8. Release conclusion

- **T-26 functional criterion:** demonstrated on PostgreSQL 19.0. Both restart durability and competing-worker exclusivity pass against real PostgreSQL.
- **Task/Checkpoint domain and persistence contracts:** covered by domain tests, PostgreSQL repository tests, tenant-scoped persistence, SQL constraints/triggers and canonical SQL evidence.
- **Task lease/scheduler behavior:** covered, including concurrent eligible-task claims, expiry/reclaim, fencing advancement and stale-owner rejection.
- **Step-level crash recovery:** persistence protocol is covered at the Store boundary, but runtime orchestration and mid-completion rollback still need direct tests.
- **Compatibility:** PG15/16 evidence is absent from the current Rust CI run and must be addressed before claiming acceptance across the canonical matrix.

**Decision:** M4 is **functionally demonstrated for T-26 on PostgreSQL 19, but not yet fully evidence-complete for a matrix-wide release claim**. Close G-01 and G-03 before declaring the complete Task/Checkpoint acceptance suite release-certified; G-02 should be included in the same focused verification follow-up. This conclusion does not imply a known runtime defect, physical database restore certification, production SRE sign-off, provider reconciliation, or exactly-once external side effects.

No new product requirement was created by this review. Any change to the PostgreSQL compatibility matrix or provider/scheduler scope requires an explicit project decision.
