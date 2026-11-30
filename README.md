# Qembed Object Runtime — полный технический паспорт проекта

**Единый документ проекта, функциональности, архитектуры, выполненных работ и доказательств.**
Срез: 2026-11-30. Ветка: main. Базовый commit перед консолидацией: `d2180fd3f8f614bcbd59474d875984c9ae1ac35e`.

## 1. Назначение и статус

Qembed Object Runtime — модульный Rust runtime для tenant-scoped объектов и их версий, snapshots, invocation orchestration, LLM/provider calls, безопасного tool execution, memory/knowledge retrieval и асинхронных задач. PostgreSQL является авторитетным источником бизнес-состояния. Асинхронная доставка построена на Transactional Outbox и NATS JetStream; HTTP API — Axum + Tower.

Проект активно развивается. M1a walking skeleton, Owner API, tenant-scoped Store, invocation lifecycle, outbox/JetStream, tool security, knowledge/retrieval, memory, rate limiting, kill switch, caller deletion и M4 Task/Checkpoint получили реализацию и тестовое покрытие в разной степени. M4 acceptance hardening завершил G-01 и G-02; G-03 остаётся открытым. Этот документ не объявляет проект production-ready.

## 2. Реальный состав Cargo workspace

Текущий корневой Cargo.toml перечисляет **семь crates**. Ранее созданные документы сообщали о шести; это историческое описание больше не соответствует manifest. qembed-eval — бинарная цель внутри qembed-runtime, а не отдельный crate.

| Crate | Ответственность |
|---|---|
| qembed-domain | Типизированные ID, domain entities, Principal/Scope/Caller, state machines, policy/capability contracts и broker-neutral ports |
| qembed-kmcp | Provider-neutral RT-050 Key Management Control Plane: lifecycle policy, orchestration и adapter ports |
| qembed-store | SQLx/PostgreSQL repositories, tenant transactions, migrations, RLS integration, CAS, leases/fencing, durable state и recovery |
| qembed-llm | Chat-provider abstraction, deterministic mock, structured output, usage normalization и provider error mapping |
| qembed-tools | Tool binding/version validation, encrypted command payloads, SSRF-safe DNS/pinned connections, redirects, execution и reconciliation |
| qembed-runtime | Invocation orchestration, budgets, workers, cancellation, kill switch, outbox relay, knowledge ingestion и TaskWorker |
| qembed-api | Axum HTTP handlers, authentication boundary, DTO/error mapping, health/readiness, composition root и concrete infrastructure adapters |

### 2.1. Dependency rules

Domain не зависит от SQLx, HTTP framework, provider SDK или NATS SDK. Store реализует persistence ports. Runtime координирует domain contracts и ports. API — transport adapter и composition root. Axum/Tower types не должны проникать в Domain/Runtime. async-nats и JetStream-specific types ограничены concrete infrastructure adapters/composition root. Store не вызывает NATS. Listener/process lifecycle принадлежит host executable, а не библиотечному API crate.

**Архитектурное расхождение:** старый roadmap запрещал седьмой crate, но текущий manifest включает qembed-kmcp. Это реальное состояние исходников, а не предположение; необходимо отдельно согласовать/обновить архитектурную политику, а не скрывать расхождение.

## 3. Toolchain и validation baseline

- Rust edition 2024; закреплённый toolchain/MSRV — Rust 1.100.0.
- PostgreSQL CI target — PostgreSQL 19; pgvector 0.8.7.
- HTTP — Axum 0.8.4 + Tower 0.5.2; Owner API остаётся HTTP/JSON.
- Persistence — SQLx 0.8.6.
- Messaging — async-nats 0.53.0 / JetStream за broker-neutral ports.
- Distributed rate-limit adapter использует Valkey/Redis protocol.
- Workspace lint запрещает unsafe Rust.

Локальные проверки: `cargo fmt --all -- --check`, `cargo check --workspace --all-targets`, `cargo clippy --workspace --all-targets -- -D warnings`, `python3 scripts/check_architecture.py`, `bash scripts/test-postgres.sh`. SQLx workflow: `cargo sqlx prepare --check`, затем `SQLX_OFFLINE=true cargo check --workspace`. Database guarantees проверяются на реальном PostgreSQL; mock repository не заменяет RLS, CAS, fencing, concurrency или rollback tests.

## 4. Реализованная функциональность

### 4.1. Identity, tenant scope и domain contracts

Реализованы typed IDs и доменные модели Tenant, Principal, Caller, Object, ObjectVersion, Snapshot, Invocation, Task, Checkpoint, Knowledge, ToolExecution и policy state. Principal — аутентифицированная identity; Caller — отдельная execution identity, выбираемая через явную tenant-scoped delegation. Scope переносит доверенный tenant/principal context. Входной DTO не может самостоятельно создать доверенный Principal или Scope. AllowedCommand имеет закрытую mint boundary и защищён compile-fail контрактами от внешнего конструирования/клонирования/serde-подделки.

### 4.2. PostgreSQL Store

SQLx migrations выполняются явным migration runner; обычное подключение к БД не запускает DDL. Tenant transaction wrapper устанавливает transaction-local context из trusted Scope. Реализованы RLS/role separation, composite tenant foreign keys, CAS и fencing. Snapshot хранит точные canonical JSON bytes отдельно от JSONB projection; JSONB не используется для восстановления исходных canonical bytes. Append-only и immutable records защищены constraints/triggers и минимальными grants. Tenant-scoped UUIDs намеренно не обязаны быть глобально уникальными, чтобы не создавать cross-tenant existence side channel.

### 4.3. Object lifecycle и Owner API

Реализованы создание объектов и draft versions, publication/immutable published versions, snapshots, Owner authentication и HTTP/JSON API. Owner authentication проверяет persisted credentials; Principal/Scope создаются только после auth boundary. API предоставляет create object/version, publish, invoke и invocation inspection/read flows, а также anonymous/principal invocation adapters и health/readiness. Owner request body ограничен 256 KiB. Handler отвечает за transport parsing, validation, auth boundary и response mapping; use cases остаются в Runtime.

### 4.4. Invocation, budgets и provider calls

Begin-invocation атомарно резервирует idempotency key, budget и durable invocation/event/outbox state. Повтор idempotency key возвращает прежний invocation и не создаёт вторую reservation. Budget reservation/settlement выполняются tenant-scoped PostgreSQL transactions с фиксированным lock order. Нормализованный provider usage заменяет estimate, а не прибавляется к нему. Missing/malformed usage не считается нулём: сохраняется estimate и degraded reason. Provider-call attempt ledger различает NotStarted, MayHaveBeenSent, ResponseReceived, ConfirmedNotAccepted и OutcomeUnknown. Timeout/crash после возможной отправки не разрешает автоматический retry без reconciliation или доказанной upstream idempotency.

### 4.5. Invocation worker lifecycle

Реализованы invocation leases, heartbeat, reclaim, monotonic fencing tokens, CAS state transitions, cancellation, read API и worker lifecycle. Stale worker не может записать результат после потери lease. Invocation и ToolExecution имеют независимые lease/fencing proofs. Unknown outcome не повторяется автоматически; terminal resolution требует reconciliation.

### 4.6. Transactional Outbox и NATS JetStream

PostgreSQL commit всегда предшествует NATS I/O. Relay получает delivery claim с lease/fencing, публикует versioned minimal envelope, ждёт PubAck и сохраняет append-only publication receipt. Durable pull consumer проверяет durable PostgreSQL state, получает execution lease и отправляет ACK только после commit результата. Семантика — at-least-once, не exactly-once. Duplicate delivery безопасна только при стабильной logical identity и идемпотентных Store transitions. PostgreSQL остаётся источником recovery; sweeper создаёт durable replay request для застрявших runnable invocation. Unknown provider outcomes не переигрываются как обычные retries.

### 4.7. Tool execution и SSRF safety

Tool execution использует immutable tool versions, object bindings и monotonic binding_version. AllowedCommand, current binding и execution lease проверяются до side effect. ToolExecution имеет независимые optimistic version, lease и fencing token. Неоднозначный внешний результат переводится в Unknown и требует reconciliation. Сетевой слой разрешает A/AAAA целиком, отклоняет mixed public/private и запрещённые адреса, подключается к проверенному IP (pinned connect), сохраняет TLS SNI/hostname validation и повторно проверяет redirects; proxy environment не должен обходить egress policy. Command payload хранится отдельно и envelope-encrypted; raw payload/secrets не должны попадать в events/API/logs. Tool Enablement Gate проверяет SSRF, capability, binding, lease, Unknown/reconciliation и payload hygiene.

### 4.8. Knowledge, retrieval, citations и memory

Реализованы Knowledge domain model, revision commits, document/chunk visibility intervals, embedding model registry, revision-filtered retrieval, invocation revision pinning и GC exclusion. Revision commit проверяет полноту indexing для активных моделей, меняет intervals и пишет revision log/event/outbox атомарно. Retrieval обязан фильтровать revision visibility до top-k ranking. Invocation pin защищает видимую revision от GC; GC сериализуется с pin/commit через row locks. HNSW индексы provision-ятся per model/dimension; ANN не должен обходить revision visibility. Citation provenance verifier проверяет bounded V1–V7 evidence. Memory promotion — новая Owner-authored Verified row; candidate UPDATE до Verified запрещён. Caller-level isolation отделяет episodic memory по Caller, semantic memory остаётся tenant-scoped.

### 4.9. Rate limiting, kill switch и deletion

Реализованы distributed rate-limit contracts/adapter и hierarchical kill-switch evaluation с deny-dominant precedence: выключение Platform/Tenant/Object/Tool нельзя переопределить нижним enabled switch. External Caller deletion использует durable append-only ledger/tombstones и replay-safe restore flow; caller-derived data не должны возвращаться после backup restore до завершения ledger replay.

### 4.10. RT-050 Key Management Control Plane

qembed-kmcp содержит provider-neutral lifecycle policy, orchestration и adapter ports. Архитектура разделяет KMCP administrator, Signer, PostgreSQL verifier и audit exporter. Runtime не должен управлять key registry. Key lifecycle monotonic: active → retired → revoked; emergency revoke может идти active → revoked. Конкретный KMS/HSM/secret-store provider, admin OIDC/SSO mapping и production key custody остаются открытыми решениями; наличие policy core не означает production-ready key management.

### 4.11. Task / Checkpoint M4

Task — durable parent across Invocation attempts. Task lease/fencing и Invocation lease/fencing независимы. Step Started marker коммитится до handler I/O; stable Task/step idempotency key и immutable input hash повторно используются при retry. Cursor advancement, immutable checkpoint insertion и Started → Completed ledger transition коммитятся атомарно. Worker-side restart проверен против того же PostgreSQL instance; это не physical DB backup/restore и не OS-level process-kill certification.

## 5. История работ по этапам

| Направление | Выполненный результат |
|---|---|
| Workspace / tooling | Cargo workspace, dependency boundaries, lint/format/CI, PostgreSQL harness, SQLx offline validation |
| M1a Domain/Store | IDs, Principal/Scope, AllowedCommand, tenant transaction, RLS, auth, object/version/snapshot repositories, Owner API, invocation start/idempotency, budget reservation, provider attempt state |
| M1a walking skeleton | create → publish → invoke → retrieve result с mock ChatProvider и PostgreSQL integration |
| M1b async execution | Outbox dispatcher, JetStream publisher, durable pull consumer, retry/backoff/DLQ, PostgreSQL recovery/sweeper |
| Tool security | SSRF pinned connect, binding/version, encrypted payload, leases/fencing, Unknown/reconciliation, payload hygiene gate |
| Knowledge/M2 | revision commits, ingestion, filtered retrieval, pinning/GC, embeddings/model registry, citation provenance, memory promotion |
| Runtime governance | distributed rate limiting, hierarchical kill switch, caller deletion ledger |
| RT-050 | ContextIssuer/signed transaction context integration, KMCP policy core/ports; SQL production migration отдельно gated |
| M4 | Task/Checkpoint repositories, worker lease, step idempotency, acceptance hardening |

## 6. M4 acceptance evidence

RUST-099 PR #178 / CI run #46296741724: 468 tests passed, 0 failed, 8 skipped. G-01 закрыт: PostgreSQL-backed tests вызывают TaskWorker::execute_step и проверяют stable key across Invocation attempts, handler error recovery, Task lease loss, Invocation lease loss и resume без повторного вызова уже завершённого step. G-02 закрыт: test-only PostgreSQL trigger падает при Checkpoint INSERT после cursor UPDATE; fresh transactions подтверждают неизменность Task version/cursor, отсутствие partial checkpoint и сохранение Started ledger row.

G-03 открыт: acceptance baseline требует PostgreSQL 15/16 evidence, но Rust CI matrix сейчас PostgreSQL 19 only. Требуется либо добавить PG15/16 в CI, либо явно пересмотреть compatibility requirement утверждённым решением. Не заявлять PG15/16 support на основании PG19 tests.

## 7. CI, evidence и ограничения

- Текущий baseline: Rust 1.100.0 / PostgreSQL 19 / pgvector 0.8.7.
- RUST-099: run #46296741724; 468 passed, 0 failed, 8 skipped.
- Cleanup PR #182 удалил только orphan CLI source; workflow #46357377979 завершился успешно по всем четырём jobs; merge commit d2180fd3f8f614bcbd59474d875984c9ae1ac35e.
- Cross-reference/doc correction PR #181 merged as ad9ce812718f80013b07ad0cad7a3e88671d70a9.
- CI green подтверждает только конкретный commit/jobs; исторические counts не переносятся на другой run.

Не подтверждены: physical PostgreSQL backup/restore certification; OS-level process-kill; production scheduler/worker deployment topology; production monitoring/SLO/runbooks; provider-specific reconciliation до выбора provider; exactly-once arbitrary external side effects; полный PostgreSQL 15/16 compatibility matrix; production approval RT-050.

## 8. Обязательные security/design invariants

1. Tenant/Principal identity берётся из trusted authentication/transaction context, никогда из user DTO.
2. Tenant-scoped repository access требует trusted Scope; RLS/composite FKs тестируются с реальными PostgreSQL roles.
3. Invocation и ToolExecution leases/fencing независимы; state writes проверяют CAS и current tokens.
4. External network calls не выполняются внутри SQL transactions.
5. Unknown external outcomes не retried автоматически.
6. PostgreSQL — source of truth; JetStream — transport.
7. Outbox/consumer semantics at-least-once + idempotency, не exactly-once.
8. Published snapshots/versions и append-only evidence immutable.
9. Tool payload/secrets minimized, encrypted и исключены из logs/events/API.
10. Production approval не выводится только из unit tests, CI green или prototype evidence.

## 9. Открытые решения и следующие шаги

- Закрыть G-03: PG15/16 evidence либо formal compatibility policy change.
- Завершить production RT-050 SQL migration/release gates и independent security review до применения в production.
- Выбрать concrete KMCP signer/key provider, KMS/HSM custody, admin identity/approval, audit sink и rotation runbook.
- Зафиксировать deployable process topology, scheduler/worker lifecycle, observability, SLOs, backup/restore и incident runbooks.
- Выбрать provider-specific reconciliation/idempotency contracts до включения ambiguous external write retries.
- Согласовать расхождение между историческим шестикратным crate policy и текущим семикратным Cargo workspace.

## 10. Удалённые и сохранённые файлы

Удалён `crates/qembed-store/src/bin/qembed-control-plane-migrate.rs`: Cargo manifest направляет binary target на `src/bin/control_plane_migrate.rs`; удалённый альтернативный main использовал неправильную переменную application DB credential. Правильный migration CLI сохранён.

В tracked tree не обнаружено бинарных build artifacts, target directories, generated executables или exact duplicate blobs. Rust source, Cargo manifests/lockfile, SQLx migrations, integration tests, test fixtures/certificates, scripts и CI workflows сохранены. Не удалять миграции и тесты по признаку возраста: они являются частью воспроизводимости и истории схемы.

## 11. Реестр прежних Markdown-документов и перенесённые темы

Следующие материалы были изучены и их уникальные темы сведены в этот паспорт. Нормативные и исторические детали, не перечисленные дословно, больше не являются отдельными текущими файлами; актуальные обязательные контракты должны поддерживаться в этом README и коде.

### Project/roadmap/tooling

- ROADMAP_RUST_v1.md — milestone principles, crate boundaries, test policy, RUST task plan, toolchain policy; его статусные утверждения о шести crates уступают текущему Cargo.toml.
- RUST_PROJECT_REPORT.md — project status, architecture summary, completed milestones, CI evidence, G-01/G-02 closure and G-03 gap.
- .sqlx/README.md — SQLx offline metadata generation/check workflow.
- crates/qembed-store/migrations/README.md — explicit migration runner, migration chain boundaries, tenant keys, snapshots, budgets, provider attempts, invocation, tool execution, caller delegation, anonymous context, kill switches, knowledge, HNSW, revision pinning and Task/Checkpoint persistence.
- docs/DOCUMENTATION_AUDIT.md — Markdown inventory, link audit, exact duplicate scan and cleanup disposition.

### Accepted ADRs and normative contracts

- ADR-RT-048_NATS_JETSTREAM_TRANSPORT.md — PostgreSQL source of truth, outbox→JetStream→worker sequence, PubAck receipt, ACK-after-commit, at-least-once, replay recovery, trust boundary, retry/DLQ and role-specific credentials.
- ADR-RT-050-KEY-MANAGEMENT-CONTROL-PLANE.md — separation of KMCP, signer, verifier, audit exporter and human operator roles; key lifecycle and admin authorization.
- ADR-RT-050-RUST-CONTEXT-ISSUER.md — Ed25519 signed transaction context, transaction/backend/database binding, claims, key lifecycle, token expiry, fail-closed behavior and production gates.
- ADR-RT-053-AXUM-TOWER-HTTP-TRANSPORT.md — Axum + Tower is the accepted HTTP stack; Owner API stays HTTP/JSON; Connect/gRPC/Protobuf are not adopted by that ADR.
- ADR-RUST-058-DISTRIBUTED-RATE-LIMITING.md — distributed rate-limit architecture.
- ADR-RUST-059-HIERARCHICAL-KILL-SWITCH.md — hierarchical deny-dominant switch semantics.
- ADR-RUST-061-EXTERNAL-CALLER-DELETION-LEDGER.md — append-only external deletion ledger, tombstone sequencing and restore replay.
- BEGIN_INVOCATION_TRANSACTION.md — idempotency-first atomic invocation begin ordering and locking.
- CHAT_PROVIDER_CONTRACT.md and DETERMINISTIC_MOCK_CHAT_PROVIDER.md — provider boundary, normalized response/usage and deterministic test provider.
- ERROR_HANDLING.md — error classes, HTTP mapping, retry safety and Unknown handling.
- HEALTH_CHECKS.md — liveness/readiness and dependency health semantics.
- INVOCATION_CANCELLATION.md, INVOCATION_IDEMPOTENCY_CONTRACT.md, INVOCATION_LEASES_AND_FENCING.md, INVOCATION_READ_API.md, INVOCATION_WORKER_LIFECYCLE.md — cancellation, replay, leases/fencing, read projection and worker state machine.
- OWNER_API_HTTP.md and OWNER_API_PUBLICATION_VALIDATION.md — Owner routes, authentication, DTO/error behavior and publication validation; unavailable M0 v2.2 requirements are not reconstructed.
- PRINCIPAL_CALLER_DELEGATION.md — explicit non-transitive Principal→Caller delegation and revocation race.
- PROVIDER_USAGE_SETTLEMENT.md and TOKEN_BUDGET_RESERVATION.md — estimate/actual settlement, UTC counters, lock order and ambiguous provider attempt reconciliation.
- RT-050_KMCP_CORE.md and RT-050_KMCP_ADAPTER_PORTS.md — provider-neutral key lifecycle, orchestration and adapter boundaries.
- STORE_ROLE_MATRIX.md — database role capabilities and tenant boundary.
- TASK_CHECKPOINT_DOMAIN_CONTRACT.md, TASK_CHECKPOINT_PERSISTENCE.md, TASK_SCHEDULER_WORKER.md, TASK_STEP_IDEMPOTENCY.md — Task parent lifecycle, lease, immutable checkpoints and stable step key/input hash.

### Task implementation, acceptance and test evidence

- RUST-044_OWNER_API_IMPLEMENTATION.md and RUST-044_USER_BEHAVIOR_SIMULATION.md — Owner API implementation status and behavior scenarios.
- RUST-045_WALKING_SKELETON_E2E.md — real PostgreSQL create→publish→invoke→result E2E boundary.
- RUST-046_DB_PROVENANCE_EVIDENCE.md — DB provenance and Caller isolation.
- RUST-047_FAILURE_INJECTION.md and RUST-064_FAILURE_INJECTION.md — failure injection and M1b recovery matrix.
- RUST-048_M1A_ACCEPTANCE_MATRIX.md and RUST-049_M1A_TEST_EVIDENCE.md — M1a acceptance/evidence and test artifact scope.
- RUST-051_OUTBOX_DISPATCHER.md, RUST-051B_JETSTREAM_PUBLISHER.md, RUST-052A_DURABLE_PULL_CONSUMER.md, RUST-052B_RETRY_BACKOFF_DLQ.md, RUST-052C_POSTGRES_RECOVERY.md — Outbox, JetStream publishing/consuming, retries, DLQ and PostgreSQL recovery.
- RUST-062_RESERVATION_SWEEPER.md — conservative reservation expiry/release eligibility.
- RUST-065_KNOWLEDGE_DOMAIN_MODEL.md, RUST-066_KNOWLEDGE_REVISION_COMMIT.md, RUST-069_REVISION_FILTERED_RETRIEVAL.md, RUST-072_RETRIEVAL_PINNING_GC.md, RUST-073_CITATION_PROVENANCE_VERIFIER.md, RUST-074_APPLICATION_PROVENANCE_CALLER_ISOLATION.md, RUST-075_MEMORY_PROMOTION.md, RUST-076_KNOWLEDGE_CONCURRENCY_GC.md, RUST-077_TYPED_POLICY_EVALUATION.md — Knowledge, revision visibility, retrieval, GC, citation provenance, memory promotion and typed policy decisions.
- RUST-090_TOOL_EXECUTION_FAILURE_INJECTION.md, RUST-091_EVENT_LOG_API_PAYLOAD_HYGIENE.md, RUST-092_TOOL_ENABLEMENT_TEST_GATE.md — external side-effect failure semantics, payload privacy and mandatory tool gate.
- RUST-097_M4_ACCEPTANCE_SUITE.md, RUST-098_M4_RELEASE_GAP_REVIEW.md, RUST-099_TASKWORKER_ACCEPTANCE_TESTS.md — M4 acceptance, exact gap review and G-01/G-02 closure evidence.
- SEMANTIC_VALIDATION_COVERAGE.md — distinction between canonical-byte integrity and semantic/citation validation.
- M0_SPEC_GAPS.md and M1A_RELEASE_NOTES.md — unavailable baseline source, release limitations and explicit prohibition on reconstructing M0 v2.2.

## 12. Final documentation state

Этот README становится единственным Markdown-файлом в репозитории. Он объединяет архитектуру, функциональность, историю работ, CI evidence, gaps и реестр прежних материалов. Исходный M0 v2.2, отсутствующий в репозитории, не реконструируется. Нормативные требования из старых документов теперь должны изменяться централизованно в этом файле через review/PR.