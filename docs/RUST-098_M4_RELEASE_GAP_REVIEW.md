# M4 release-gap review (RUST-098)

## Purpose

Review whether the guarantees introduced for M4 Tasks and Checkpoints are adequately covered by automated acceptance tests and CI evidence.

This is an evidence-based review, not an implementation task. It must distinguish:
1. **M4 acceptance gaps** — a documented M4 guarantee lacks a test, the test does not exercise the relevant boundary, or the available evidence is insufficient.
2. **Operational improvements** — useful production-readiness work that is not required to demonstrate the current M4 contract.
3. **Deferred or decision-dependent areas** — work that depends on a provider, infrastructure choice, or a separately approved project decision.

Do not promote an operational improvement into a mandatory M4 gap without an authoritative requirement.

## Review baseline

Use the current versions of:

- `ROADMAP_RUST_v1.md`, M4 tasks RUST-093…RUST-097;
- `docs/TASK_CHECKPOINT_DOMAIN_CONTRACT.md`;
- `docs/TASK_SCHEDULER_WORKER.md`;
- `docs/TASK_STEP_IDEMPOTENCY.md`;
- `docs/RUST-097_M4_ACCEPTANCE_SUITE.md`;
- canonical acceptance plan `qembed-sql/acceptance_T-01_to_T-64.md`, especially T-26;
- relevant Rust domain, Store, worker, and PostgreSQL integration tests;
- CI workflow and the actual run/artifact evidence for the reviewed commit.

The surviving M0 v2.2 source is unavailable. Do not reconstruct requirements from it. Treat the explicitly approved RUST-093 Task/Checkpoint contract as a new project decision, not as recovered M0 behavior.

## Review dimensions

Map each documented guarantee to its implementation boundary, test(s), and CI evidence. At minimum inspect:

- Task as a long-lived parent of multiple distinct Invocation records;
- Task state transition rules and terminal-state behavior;
- immutable Checkpoint history, contiguous sequence/step progression, and progress continuity across Invocation boundaries;
- tenant isolation, repository CAS, database constraints, and atomic cursor/history persistence;
- exclusive Task lease, expiry/reclaim, fencing-token advancement, and stale-owner rejection;
- independent Task and Invocation lease proofs for step completion;
- durable Started-before-handler and atomic Completed + checkpoint + cursor commit;
- resume behavior for completed steps, changed input hashes, and ambiguous Started outcomes;
- worker restart durability and competing-worker claim exclusivity required by T-26;
- whether failure-injection cases cover the documented crash windows and whether the CI evidence actually runs them.

For each item classify coverage as **covered**, **partially covered**, **not covered**, or **not applicable**. A test name alone is not evidence: inspect assertions, database boundary, concurrency setup, and CI execution.

## Required deliverables

Create `docs/RUST-098_M4_RELEASE_GAP_REVIEW.md` containing:

1. Review scope, commit/revision inspected, and source baseline.
2. A gap matrix with columns: guarantee/criterion, authoritative source, implementation boundary, test/evidence, coverage status, severity, and conclusion.
3. Confirmed M4 acceptance gaps, if any, with the smallest justified follow-up task for each.
4. Operational improvements explicitly separated from M4 blockers.
5. Deferred/provider-dependent items and the decision or dependency that blocks them.
6. A clear release conclusion: whether the documented M4 contract is sufficiently demonstrated by current automated evidence, and exactly what that conclusion does and does not claim.

Link relevant tests, source files, CI runs, and artifacts. Do not infer passing status from workflow configuration; verify run results for the inspected revision.

## Out of scope

- Implementing missing functionality or adding tests as part of the review itself.
- Physical PostgreSQL backup/restore certification, production restore-runbook execution, or OS-level process-kill testing unless an authoritative M4 requirement is found.
- General production deployment/SRE/compliance sign-off.
- Exactly-once guarantees for arbitrary external side effects; the existing contract requires upstream idempotency or reconciliation for ambiguous outcomes.
- Reconstructing the unavailable M0 v2.2 specification or inventing new acceptance requirements.

## Definition of Done

- Every M4 guarantee in the approved project contract and RUST-093…097 is mapped to concrete evidence or explicitly marked as a gap.
- T-26 is evaluated against the canonical acceptance criterion and the actual RUST-097 PostgreSQL evidence.
- M4 blockers, operational improvements, and deferred items are clearly separated and justified.
- The report makes no broader claim than the inspected source and test evidence supports.
- Any proposed new requirement is labeled as a new project decision and requires explicit approval; it is not silently attributed to M0.
