# Qembed Object Runtime — Rust project report

> Living project record. This file is the primary status, implementation-history, and test-evidence document for the Rust repository.
>
> Last reconciled: 2026-11-30. Repository baseline: `main` at `cbed58b80710efd85bb3b0e2618fceab4d70d88e`.

## 1. Current status

The Rust workspace is an actively developed modular runtime. The latest recorded milestone is M4 Task/Checkpoint acceptance hardening.

- RUST-097: M4 acceptance suite was completed and merged.
- RUST-098: evidence-based M4 release-gap review was published.
- RUST-099: gaps G-01 and G-02 were closed with runtime orchestration and PostgreSQL rollback acceptance tests.
- G-03 remains open: PostgreSQL 15/16 compatibility evidence versus the actual PostgreSQL 19 CI target must be resolved by an explicit compatibility decision. Do not claim PG15/16 support from the current CI.
- No production-readiness claim is made by this report.

## 2. Architecture baseline

The workspace contains six crates; `qembed-eval` remains a binary target inside `qembed-runtime`.

| Crate | Responsibility |
|---|---|
| `qembed-domain` | IDs, entities, Scope/Principal, state machines, policy contracts and ports |
| `qembed-store` | SQLx repositories, PostgreSQL transactions, tenant context, CAS/fencing and persistence |
| `qembed-llm` | Chat-provider adapters, capability negotiation, structured output and usage/error mapping |
| `qembed-tools` | Tool adapters, execution/reconciliation and network safety |
| `qembed-runtime` | Orchestration, budgets, invocation/task workers and retrieval coordination |
| `qembed-api` | Axum HTTP handlers, auth boundary, DTO/OpenAPI and composition root |

Architectural invariants recorded in the accepted roadmap/contracts:

- Domain does not depend on adapters or transport frameworks.
- Axum + Tower is the accepted HTTP transport stack (ADR-RT-053); Owner API remains HTTP/JSON.
- PostgreSQL is authoritative for durable business state. Outbox delivery is at-least-once; consumers must be idempotent.
- Invocation and ToolExecution use independent leases/fencing proofs. Writes use CAS over tenant, identity, token and version.
- `Unknown` is not automatically retryable; reconciliation or proven upstream idempotency is required.
- External network calls do not run inside SQL transactions.
- Tenant-scoped repository operations use trusted Scope/Principal context; caller identity is validated through delegation, not accepted from an untrusted DTO/header.
- No seventh crate or silent architecture/contract change without an explicit decision.

## 3. Completed work and milestone history

This report consolidates the milestone record; detailed contracts and accepted decisions remain in the reference documentation until the documentation cleanup audit is complete.

| Area | Recorded outcome | Evidence/status |
|---|---|---|
| Workspace and crate boundaries | Six-crate workspace and architecture checks | Current CI runs architecture-boundary check |
| PostgreSQL Store | SQLx repositories, migrations, tenant-scoped transactions, RLS/CAS/fencing tests | PostgreSQL integration suite in CI |
| Owner API | HTTP/JSON API implemented on Axum + Tower | ADR-RT-053; implementation merged in PR #62 |
| Invocation lifecycle | Atomic begin, idempotency, cancellation, leases/fencing, worker lifecycle and read API | Contract docs and task PR history |
| Outbox / NATS | PostgreSQL outbox and broker-neutral ports with JetStream adapter work | RUST-051/RUST-052 task records |
| Knowledge and retrieval | Revision model, pinned retrieval, citation provenance, memory promotion and concurrency/GC work | RUST-065 through RUST-077 task records |
| Tool execution security | SSRF, capability, binding, lease, Unknown/reconciliation and payload-hygiene gates | Mandatory Tool Enablement CI gate |
| M4 Task/Checkpoint | Task durability, step idempotency, checkpoint persistence and worker acceptance | RUST-097–099; G-01/G-02 closed, G-03 open |

## 4. Verified test and CI evidence

### Latest main CI

- Commit: [`cbed58b80710efd85bb3b0e2618fceab4d70d88e`](https://github.com/qembed/qembed-object-runtime/commit/cbed58b80710efd85bb3b0e2618fceab4d70d88e)
- Workflow run: [Rust CI #46297894376](https://github.com/qembed/qembed-object-runtime/actions/runs/46297894376)
- Result: all four jobs succeeded:
  - changed-file classification;
  - documentation whitespace check;
  - Tool Enablement Gate;
  - Rust 1.100.0 / PostgreSQL 19 / pgvector 0.8.7 format, check, lint and test job.
- The Rust job passed formatting, workspace check, Clippy, dependency report, architecture boundaries, compile-fail contracts, SQLx metadata/offline checks, PostgreSQL workspace tests and evidence uploads.
- The RUST-099 PR acceptance run [#46297413338](https://github.com/qembed/qembed-object-runtime/actions/runs/46297413338) recorded 468 passed, 0 failed, 8 skipped. The latest main run is green; do not transfer that historical test count to a different run unless its artifact is inspected.

### Test policy

Use the test level that matches the boundary:

- unit tests for deterministic domain logic and state transitions;
- compile-fail tests for type-level restrictions;
- integration tests for adapter and crate boundaries;
- real PostgreSQL tests for RLS, transaction, CAS, fencing, concurrency and rollback guarantees;
- end-to-end tests for API → runtime → Store/provider behavior.

Mocks do not replace PostgreSQL evidence for database guarantees. Every completed task should record exact PR/merge commit, CI run, relevant test names, and passed/failed/skipped counts when available.

## 5. Open work and risks

| Item | Status | Required next action |
|---|---|---|
| G-03 PostgreSQL compatibility | OPEN | Decide whether the supported matrix is PostgreSQL 19 only or whether PG15/16 must be added; align roadmap, README, SQL contracts and CI before claiming support |
| Operational release readiness | Not certified here | Separate work for deployment, backup/restore, monitoring, process lifecycle and operational runbooks |
| Provider/external integration coverage | Scope-dependent | Add real-provider or contract evidence only where the product requirements require it |
| Documentation consolidation | IN PROGRESS | Complete file-by-file classification; preserve normative ADR/contracts and verified test evidence |

### Known documentation inconsistency to resolve

The current README still describes Rust 1.85 and PostgreSQL 16.4, while the current roadmap and CI declare Rust 1.100.0 and PostgreSQL 19. This report follows the current roadmap/CI evidence. The compatibility question G-03 remains open; do not infer PG15/16 support.

## 6. Documentation policy

This report is the primary project-status and work-history document.

- `README.md` is a short entry point linking here and giving only the essential workspace/test commands.
- Accepted ADRs and normative contracts are retained as reference material until each has been classified and its operative requirements captured here or in a successor contract.
- Historical task reports and duplicate progress summaries may be removed only after their unique decisions, test names, PR/commit links, CI evidence and unresolved items have been transferred into this report.
- CI workflows, migration instructions, SQLx metadata guidance and security contracts are not deleted merely because they are Markdown.
- No requirement is reconstructed from the unavailable M0 v2.2 source.

## 7. Evidence update format

For each newly completed task, add a row to the milestone history and record:

1. task ID and concise scope;
2. implementation outcome;
3. PR URL and merge commit;
4. exact CI run URL and conclusion;
5. test names and passed/failed/skipped counts, if available;
6. remaining limitations and follow-up task.

A green CI run is evidence for the commit and jobs it actually tested; it is not blanket production approval.
