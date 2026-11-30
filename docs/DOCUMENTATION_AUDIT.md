# Rust Markdown documentation audit

**Baseline:** `main` after the project-report consolidation merge
**Inventory:** 66 Markdown files (recursive tree, 2026-11-30)
**Purpose:** per-file disposition before any archival or deletion.

## Disposition rules

- **KEEP — normative:** accepted architecture, domain/API/SQL contract, security boundary, or roadmap source. Do not delete as historical prose.
- **KEEP — evidence:** acceptance criteria, test matrix, CI/release evidence, failure-injection record, or implementation boundary needed to interpret test coverage.
- **KEEP — operational:** repository/tooling instructions used by contributors or CI.
- **REVIEW — consolidation candidate:** historical task narrative may be summarized in `RUST_PROJECT_REPORT.md`, but removal is blocked until unique assertions, evidence, and every inbound link are migrated and verified.

No file is deleted or moved by this audit. A filename or old task number alone is not evidence that a document is obsolete.

## File-by-file inventory

### Project entry points, roadmap, and tooling

| File | Disposition | Reason |
|---|---|---|
| `README.md` | KEEP — operational | Short repository entry point; points to the main report. |
| `RUST_PROJECT_REPORT.md` | KEEP — primary | Canonical current status, architecture summary, milestones, CI evidence and open gaps. |
| `ROADMAP_RUST_v1.md` | KEEP — normative | Large implementation roadmap and test/acceptance requirements; not merely a status report. |
| `.sqlx/README.md` | KEEP — operational | Explains SQLx offline metadata and the CI contract. |
| `crates/qembed-store/migrations/README.md` | KEEP — operational/normative | Documents migration ordering, schema invariants and operational boundaries. |

### Accepted architecture decisions and core contracts

| File | Disposition | Reason |
|---|---|---|
| `docs/ADR-RT-048_NATS_JETSTREAM_TRANSPORT.md` | KEEP — normative | Accepted transport, delivery, recovery and trust-boundary decision. |
| `docs/ADR-RT-050-KEY-MANAGEMENT-CONTROL-PLANE.md` | KEEP — normative | Accepted KMCP trust, identity, key lifecycle and authorization architecture. |
| `docs/ADR-RT-050-RUST-CONTEXT-ISSUER.md` | KEEP — normative/reference | Rust signed-context and transaction API contract; contains draft/open deployment gates that must remain visible. |
| `docs/ADR-RT-053-AXUM-TOWER-HTTP-TRANSPORT.md` | KEEP — normative | Accepted HTTP transport decision. |
| `docs/ADR-RUST-058-DISTRIBUTED-RATE-LIMITING.md` | KEEP — normative | Accepted rate-limit architecture and staged acceptance boundary. |
| `docs/ADR-RUST-059-HIERARCHICAL-KILL-SWITCH.md` | KEEP — normative | Accepted kill-switch evaluation architecture. |
| `docs/ADR-RUST-061-EXTERNAL-CALLER-DELETION-LEDGER.md` | KEEP — normative | Accepted external deletion-ledger and restore-replay contract. |
| `docs/BEGIN_INVOCATION_TRANSACTION.md` | KEEP — normative | Atomic begin-invocation transaction ordering and locking contract. |
| `docs/CHAT_PROVIDER_CONTRACT.md` | KEEP — normative | Domain-facing provider request/response and idempotency contract. |
| `docs/ERROR_HANDLING.md` | KEEP — normative | Explicitly normative error classification, API mapping and retry-safety rules. |
| `docs/HEALTH_CHECKS.md` | KEEP — normative | Liveness/readiness response and dependency contract. |
| `docs/INVOCATION_CANCELLATION.md` | KEEP — normative | Cancellation, fencing and external-side-effect semantics. |
| `docs/INVOCATION_IDEMPOTENCY_CONTRACT.md` | KEEP — normative | Durable idempotency reservation and replay boundary. |
| `docs/INVOCATION_LEASES_AND_FENCING.md` | KEEP — normative | Claim, heartbeat, reclaim and stale-worker fencing contract. |
| `docs/INVOCATION_READ_API.md` | KEEP — normative | Tenant-safe invocation read projection and privacy boundary. |
| `docs/INVOCATION_WORKER_LIFECYCLE.md` | KEEP — normative/reference | Durable worker state progression, restart behavior and limits. |
| `docs/OWNER_API_HTTP.md` | KEEP — normative | Authentication and public HTTP inspection contract. |
| `docs/OWNER_API_PUBLICATION_VALIDATION.md` | KEEP — normative | Publication validation, trust and atomicity requirements; explicitly tracks missing-spec gaps. |
| `docs/PRINCIPAL_CALLER_DELEGATION.md` | KEEP — normative | Authenticated Principal versus effective Caller and trusted delegation boundary. |
| `docs/PROVIDER_USAGE_SETTLEMENT.md` | KEEP — normative | Atomic usage settlement and reservation lifecycle contract. |
| `docs/RT-050_KMCP_ADAPTER_PORTS.md` | KEEP — normative/reference | KMCP adapter ownership, key custody, provisioning and failure semantics. |
| `docs/RT-050_KMCP_CORE.md` | KEEP — normative/reference | Provider-neutral KMCP state machine and concurrency contract. |
| `docs/STORE_ROLE_MATRIX.md` | KEEP — normative/operational | Database role capabilities, tenant boundary and provisioning constraints. |
| `docs/TOKEN_BUDGET_RESERVATION.md` | KEEP — normative | Token reservation, concurrency and transaction contract. |
| `docs/TASK_CHECKPOINT_DOMAIN_CONTRACT.md` | KEEP — normative | Approved Task/Checkpoint domain clarification. |
| `docs/TASK_CHECKPOINT_PERSISTENCE.md` | KEEP — normative/reference | Physical persistence and repository contract. |
| `docs/TASK_SCHEDULER_WORKER.md` | KEEP — normative/reference | Task scheduler, lease and worker ownership contract. |
| `docs/TASK_STEP_IDEMPOTENCY.md` | KEEP — normative | Durable step identity and crash-recovery safety contract. |

### Specification gaps, acceptance, implementation and test evidence

| File | Disposition | Reason |
|---|---|---|
| `docs/M0_SPEC_GAPS.md` | KEEP — normative register | Records unavailable source material and explicitly prevents reconstructing the lost M0 v2.2 specification. |
| `docs/M1A_RELEASE_NOTES.md` | KEEP — release evidence | Contains release conditions, evidence and known limitations not reducible to a simple milestone label. |
| `docs/DETERMINISTIC_MOCK_CHAT_PROVIDER.md` | KEEP — test contract | Defines deterministic fixture behavior and concurrency-safe test semantics. |
| `docs/RUST-044_OWNER_API_IMPLEMENTATION.md` | REVIEW — consolidation candidate | Increment history and remaining boundaries; verify each item against current code and report before any retirement. |
| `docs/RUST-044_USER_BEHAVIOR_SIMULATION.md` | KEEP — behavioral evidence | Records implementation-grounded scenarios, expected effects and explicit non-implemented behavior. |
| `docs/RUST-045_WALKING_SKELETON_E2E.md` | KEEP — test evidence | Defines the real-PostgreSQL end-to-end coverage and its dispatch/restart boundary. |
| `docs/RUST-046_DB_PROVENANCE_EVIDENCE.md` | KEEP — test evidence | Maps database evidence to provenance and Caller-isolation assertions, including non-goals. |
| `docs/RUST-047_FAILURE_INJECTION.md` | KEEP — test evidence | Records failure-injection scenarios and evidence limits. |
| `docs/RUST-048_M1A_ACCEPTANCE_MATRIX.md` | KEEP — acceptance evidence | Maps canonical T-01…T-64 acceptance IDs to evidence and gaps. |
| `docs/RUST-049_M1A_TEST_EVIDENCE.md` | KEEP — test evidence | Describes versioned PostgreSQL test artifacts and reproduction scope. |
| `docs/RUST-051_OUTBOX_DISPATCHER.md` | KEEP — implementation contract | Specifies the Outbox claim primitive and explicitly limits what that slice implements. |
| `docs/RUST-051B_JETSTREAM_PUBLISHER.md` | KEEP — implementation contract | Specifies publisher responsibility, failure semantics and receipt handling. |
| `docs/RUST-052A_DURABLE_PULL_CONSUMER.md` | KEEP — implementation/test evidence | Durable delivery, ACK-after-commit and duplicate-delivery evidence. |
| `docs/RUST-052B_RETRY_BACKOFF_DLQ.md` | KEEP — implementation contract | Retry, poison-message and DLQ semantics. |
| `docs/RUST-052C_POSTGRES_RECOVERY.md` | KEEP — implementation contract | PostgreSQL as recovery source of truth and durable replay rules. |
| `docs/RUST-062_RESERVATION_SWEEPER.md` | KEEP — implementation contract | Conservative reservation-release eligibility and acceptance evidence. |
| `docs/RUST-064_FAILURE_INJECTION.md` | KEEP — test evidence | M1b failure matrix and safety boundary. |
| `docs/RUST-065_KNOWLEDGE_DOMAIN_MODEL.md` | KEEP — domain contract | Knowledge identity, visibility and chunk invariants. |
| `docs/RUST-066_KNOWLEDGE_REVISION_COMMIT.md` | KEEP — persistence contract | Atomic Knowledge revision commit and Store responsibility split. |
| `docs/RUST-069_REVISION_FILTERED_RETRIEVAL.md` | KEEP — retrieval contract | Tenant scope, pinned revision and query-plan ordering. |
| `docs/RUST-072_RETRIEVAL_PINNING_GC.md` | KEEP — concurrency contract | Retrieval pin lifecycle and GC exclusion protocol. |
| `docs/RUST-073_CITATION_PROVENANCE_VERIFIER.md` | KEEP — domain/test contract | V1–V7 verifier rules, bounds and test expectations. |
| `docs/RUST-074_APPLICATION_PROVENANCE_CALLER_ISOLATION.md` | KEEP — application contract | Application provenance loading and Caller-isolation boundary. |
| `docs/RUST-075_MEMORY_PROMOTION.md` | KEEP — security contract | Owner-only memory promotion authorization and acceptance rules. |
| `docs/RUST-076_KNOWLEDGE_CONCURRENCY_GC.md` | KEEP — test evidence | Consolidated PostgreSQL concurrency and lifecycle coverage. |
| `docs/RUST-077_TYPED_POLICY_EVALUATION.md` | KEEP — policy contract | Typed Allow/Deny/Unknown decision semantics and trust boundary. |
| `docs/RUST-090_TOOL_EXECUTION_FAILURE_INJECTION.md` | KEEP — test evidence | Ambiguous external side-effect failure matrix. |
| `docs/RUST-091_EVENT_LOG_API_PAYLOAD_HYGIENE.md` | KEEP — security evidence | Payload privacy boundary, logging audit and transport/DLQ limits. |
| `docs/RUST-092_TOOL_ENABLEMENT_TEST_GATE.md` | KEEP — CI/security contract | Mandatory focused CI gate before enabling write-capable tools. |
| `docs/RUST-097_M4_ACCEPTANCE_SUITE.md` | KEEP — acceptance evidence | Task/checkpoint durability acceptance target and cases. |
| `docs/RUST-098_M4_RELEASE_GAP_REVIEW.md` | KEEP — review/evidence | Source-based M4 gap analysis, closure status and remaining G-03. |
| `docs/RUST-099_TASKWORKER_ACCEPTANCE_TESTS.md` | KEEP — acceptance evidence | Exact G-01/G-02 test intent, scope and recorded results. |
| `docs/SEMANTIC_VALIDATION_COVERAGE.md` | KEEP — domain/evidence | Distinguishes canonical-byte integrity from semantic validation coverage. |

## Link and deletion gate

The repository tree and document contents were reviewed for classification. A filename search through the GitHub code-search index returned no hits for several task-report names; this is **not** a complete inbound-Markdown-link scan and is not proof that a file is unreferenced. The roadmap and several task records contain local cross-links. Before deleting or moving any REVIEW candidate:

1. enumerate all Markdown links to the candidate across the full repository;
2. search workflows, scripts, source comments and generated documentation for references;
3. migrate unique decisions, assertions, test names, CI run IDs, limitations and unresolved items into the primary report or a successor normative contract;
4. update and verify every inbound link;
5. run documentation-link checks and the relevant CI workflow.

**Audit outcome:** no safe deletion is approved in this pass. The apparent historical task reports also carry unique implementation boundaries or test evidence. Keep them until the migration and link gate above is complete.

## Technical cross-reference pass (2026-11-30)

- Enumerated the current repository tree and checked relative Markdown links across all 66 Markdown files. Every discovered relative link target exists; no broken local Markdown links were found in this pass.
- Inspected the CI workflow documentation path filter, scripts/check_architecture.py, scripts/test-postgres.sh and the Store migration README for workflow, script and implementation references.
- Compared Git blob identities across the complete tree. No two files share an identical blob SHA; there are no exact byte-for-byte duplicate files.
- The repository does not expose an enabled GitHub code-search index in the repository metadata. Therefore, absence of search results is not treated as proof that a file has no source-code references, and no document is deleted on that basis.
- The former RUST-044 review candidate is retained. Its repeated invocation-status bullet and stale remaining-increments text were reconciled against the current Owner API handlers and PostgreSQL tests; the current implementation status is recorded in RUST-044_OWNER_API_IMPLEMENTATION.md.

**Outcome:** no Markdown file is safe to delete or move based on this scan. The only confirmed cleanup was removal of duplicated status text and correction of outdated implementation-status wording.
## Tracked-file cleanup pass (2026-11-30)

- Removed `crates/qembed-store/src/bin/qembed-control-plane-migrate.rs`: the package manifest explicitly binds the sole `qembed-control-plane-migrate` binary target to `src/bin/control_plane_migrate.rs`, and the README's documented command uses `CONTROL_PLANE_MIGRATION_DATABASE_URL`. The removed file was an unreferenced alternate `main` using `CONTROL_PLANE_DATABASE_URL`, which is the restricted application login, not the migration credential. The configured migration entry point is retained.
- No Markdown, migration, test, fixture, or normative architecture file was removed. The earlier finding that no Markdown file was safe to delete remains unchanged.