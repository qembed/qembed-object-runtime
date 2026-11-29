mod common;

use qembed_domain::ids::{
    CallerId, InvocationId, ObjectId, ObjectVersionId, SnapshotId, TaskId, TenantId, TraceId,
};
use qembed_domain::invocation_lease::InvocationLeaseStore;
use qembed_domain::invocation::FencingToken;
use qembed_domain::task_step::InvocationLeaseProof;
use qembed_runtime::task_worker::{TaskStepOutcome, TaskStepWorkerError, TaskWorker, TaskWorkerConfig};
use qembed_domain::object::Object;
use qembed_domain::object_version::ObjectVersion;
use qembed_domain::scope::Scope;
use qembed_domain::snapshot::SnapshotBuilder;
use qembed_domain::task::{Checkpoint, Task, TaskError, TaskStatus};
use qembed_domain::task_lease::{TaskCheckpointWrite, TaskLeaseClaim, TaskLeaseStore};
use qembed_domain::task_step::{
    TaskStepCompletion, TaskStepIdentity, TaskStepLease, TaskStepStart, TaskStepStartRequest,
    TaskStepStore,
};
use qembed_domain::test_support::scope_for_tenant;
use qembed_store::invocation_worker::PgExecutionStore;
use qembed_store::object_repository::ObjectRepository;
use qembed_store::run_migrations;
use qembed_store::task_repository::{TaskRepository, TaskRepositoryError};
use sqlx::PgPool;

struct Fixture {
    pool: PgPool,
    repository: TaskRepository,
    execution_store: PgExecutionStore,
    scope: Scope,
    tenant_id: TenantId,
    object_id: ObjectId,
    first_invocation: InvocationId,
    second_invocation: InvocationId,
}

async fn setup() -> Fixture {
    let pool = common::connect().await;
    run_migrations(&pool).await.expect("migrations should run");
    let context = common::signed_context(&pool).await;
    let tenant_id = TenantId::new();
    let scope = scope_for_tenant(tenant_id);
    let object_id = ObjectId::new();

    sqlx::query("INSERT INTO tenants(id) VALUES ($1::uuid) ON CONFLICT (id) DO NOTHING")
        .bind(tenant_id.to_string())
        .execute(&pool)
        .await
        .expect("tenant fixture should exist");
    let object_repository = ObjectRepository::new(context.clone());
    object_repository
        .create_object(&scope, &Object::new(object_id, tenant_id))
        .await
        .expect("Object fixture should be created");

    let version = ObjectVersion::new(ObjectVersionId::new(), tenant_id, object_id, 1)
        .expect("version number should be positive");
    let snapshot = SnapshotBuilder::new(
        SnapshotId::new(),
        tenant_id,
        object_id,
        version.id(),
        1,
        br#"{"task_repository_fixture":true}"#.to_vec(),
    )
    .build()
    .expect("snapshot fixture should be valid");
    object_repository
        .create_draft_version_with_snapshot(&scope, &version, &snapshot)
        .await
        .expect("version and snapshot fixture should be created");

    let caller_id = CallerId::new();
    sqlx::query(
        "INSERT INTO callers(id,tenant_id,token_hash,caller_kind) VALUES ($1::uuid,$2::uuid,$3,'Authenticated')",
    )
    .bind(caller_id.to_string())
    .bind(tenant_id.to_string())
    .bind([7_u8; 32].as_slice())
    .execute(&pool)
    .await
    .expect("Caller fixture should be created");

    let first_invocation =
        insert_invocation(&pool, tenant_id, object_id, caller_id, snapshot.id()).await;
    let second_invocation =
        insert_invocation(&pool, tenant_id, object_id, caller_id, snapshot.id()).await;

    Fixture {
        pool,
        repository: TaskRepository::new(context.clone()),
        execution_store: PgExecutionStore::new(context),
        scope,
        tenant_id,
        object_id,
        first_invocation,
        second_invocation,
    }
}

async fn insert_invocation(
    pool: &PgPool,
    tenant_id: TenantId,
    object_id: ObjectId,
    caller_id: CallerId,
    snapshot_id: SnapshotId,
) -> InvocationId {
    let invocation_id = InvocationId::new();
    sqlx::query(
        "INSERT INTO object_invocations(id,tenant_id,object_id,caller_id,snapshot_id,knowledge_revision,pool,status,trace_id) VALUES ($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5::uuid,0,'authenticated','Received',$6::uuid)",
    )
    .bind(invocation_id.to_string())
    .bind(tenant_id.to_string())
    .bind(object_id.to_string())
    .bind(caller_id.to_string())
    .bind(snapshot_id.to_string())
    .bind(TraceId::new().to_string())
    .execute(pool)
    .await
    .expect("Invocation fixture should be created");
    invocation_id
}

#[tokio::test]
async fn task_repository_persists_parentage_checkpoints_and_cas_transitions() {
    let fixture = setup().await;
    let task_id = TaskId::new();
    let task = Task::new(task_id, fixture.tenant_id);

    fixture
        .repository
        .create_task(&fixture.scope, fixture.object_id, &task)
        .await
        .expect("Pending Task should be created");

    let loaded = fixture
        .repository
        .load_task(&fixture.scope, fixture.object_id, task_id)
        .await
        .expect("Task should load")
        .expect("Task should exist");
    assert_eq!(loaded, task);

    assert!(
        fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                task_id,
                0,
                fixture.first_invocation,
            )
            .await
            .expect("first Invocation should attach")
    );
    assert!(matches!(
        fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                task_id,
                1,
                fixture.first_invocation,
            )
            .await,
        Err(TaskRepositoryError::DuplicateInvocation)
    ));

    assert!(
        !fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                task_id,
                0,
                fixture.second_invocation,
            )
            .await
            .expect("stale Task CAS should be a conflict")
    );

    assert!(
        fixture
            .repository
            .transition_task(
                &fixture.scope,
                fixture.object_id,
                task_id,
                1,
                TaskStatus::Running,
            )
            .await
            .expect("Pending -> Running should be valid")
    );
    assert!(matches!(
        fixture
            .repository
            .transition_task(
                &fixture.scope,
                fixture.object_id,
                task_id,
                2,
                TaskStatus::Pending,
            )
            .await,
        Err(TaskRepositoryError::Domain(
            TaskError::InvalidTransition { .. }
        ))
    ));

    let first_checkpoint = Checkpoint::new(
        task_id,
        fixture.first_invocation,
        1,
        0,
        serde_json::json!({"cursor": 0}),
    );
    assert!(
        fixture
            .repository
            .record_checkpoint(&fixture.scope, fixture.object_id, 2, &first_checkpoint)
            .await
            .expect("first checkpoint should commit")
    );

    let unattached_checkpoint = Checkpoint::new(
        task_id,
        fixture.second_invocation,
        2,
        1,
        serde_json::json!({"cursor": 1}),
    );
    assert!(
        !fixture
            .repository
            .record_checkpoint(&fixture.scope, fixture.object_id, 3, &unattached_checkpoint,)
            .await
            .expect("unattached Invocation checkpoint should be a conflict")
    );

    assert!(
        fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                task_id,
                3,
                fixture.second_invocation,
            )
            .await
            .expect("second Invocation should attach")
    );
    let second_checkpoint = Checkpoint::new(
        task_id,
        fixture.second_invocation,
        2,
        1,
        serde_json::json!({"cursor": 1}),
    );
    assert!(
        fixture
            .repository
            .record_checkpoint(&fixture.scope, fixture.object_id, 4, &second_checkpoint)
            .await
            .expect("second checkpoint should commit across Invocation boundary")
    );

    let restored = fixture
        .repository
        .load_task(&fixture.scope, fixture.object_id, task_id)
        .await
        .expect("Task should reload")
        .expect("Task should remain present");
    assert_eq!(restored.status(), TaskStatus::Running);
    assert_eq!(restored.version(), 5);
    assert_eq!(
        restored.invocation_ids(),
        &[fixture.first_invocation, fixture.second_invocation]
    );
    assert_eq!(restored.last_checkpoint_sequence(), 2);
    assert_eq!(restored.last_step_index(), Some(1));

    let checkpoints = fixture
        .repository
        .list_checkpoints(&fixture.scope, fixture.object_id, task_id)
        .await
        .expect("checkpoint history should load");
    assert_eq!(checkpoints, vec![first_checkpoint, second_checkpoint]);

    assert!(
        fixture
            .repository
            .transition_task(
                &fixture.scope,
                fixture.object_id,
                task_id,
                5,
                TaskStatus::Completed,
            )
            .await
            .expect("Running -> Completed should be valid")
    );
    assert!(
        !fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                task_id,
                6,
                InvocationId::new(),
            )
            .await
            .expect("terminal Task cannot accept a child")
    );

    let other_tenant = scope_for_tenant(TenantId::new());
    assert!(
        fixture
            .repository
            .load_task(&other_tenant, fixture.object_id, task_id)
            .await
            .expect("cross-tenant lookup should not error")
            .is_none()
    );

    fixture.pool.close().await;
}

#[tokio::test]
async fn task_repository_rejects_tenant_mismatch_and_rolls_back_failed_creation() {
    let fixture = setup().await;
    let task_id = TaskId::new();
    let task = Task::new(task_id, fixture.tenant_id);
    let other_scope = scope_for_tenant(TenantId::new());
    assert!(matches!(
        fixture
            .repository
            .create_task(&other_scope, fixture.object_id, &task)
            .await,
        Err(TaskRepositoryError::TenantMismatch)
    ));

    let missing_object = ObjectId::new();
    assert!(
        fixture
            .repository
            .create_task(&fixture.scope, missing_object, &task)
            .await
            .is_err()
    );
    let persisted: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM object_tasks WHERE tenant_id=$1::uuid AND id=$2::uuid",
    )
    .bind(fixture.tenant_id.to_string())
    .bind(task_id.to_string())
    .fetch_one(&fixture.pool)
    .await
    .expect("rollback should be queryable");
    assert_eq!(persisted, 0);
    fixture.pool.close().await;
}

#[tokio::test]
async fn task_claim_serializes_workers_and_reclaims_from_latest_checkpoint() {
    let fixture = setup().await;
    let task_id = TaskId::new();
    let task = Task::new(task_id, fixture.tenant_id);
    fixture
        .repository
        .create_task(&fixture.scope, fixture.object_id, &task)
        .await
        .unwrap();
    assert!(
        fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                task_id,
                0,
                fixture.first_invocation
            )
            .await
            .unwrap()
    );
    assert!(
        fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                task_id,
                1,
                fixture.second_invocation
            )
            .await
            .unwrap()
    );

    let first = fixture
        .repository
        .claim_task(&fixture.scope, fixture.object_id, task_id, "worker-a", 30)
        .await
        .unwrap()
        .expect("first worker should claim Pending Task");
    assert_eq!(first.task().status(), TaskStatus::Running);
    assert_eq!(first.next_step_index(), Some(0));

    let first_checkpoint = Checkpoint::new(
        task_id,
        fixture.first_invocation,
        1,
        0,
        serde_json::json!({"completed": 0}),
    );
    assert!(
        fixture
            .repository
            .record_checkpoint_owned(
                &fixture.scope,
                TaskCheckpointWrite::new(
                    fixture.object_id,
                    task_id,
                    "worker-a",
                    first.fencing_token(),
                    first.task().version(),
                    &first_checkpoint,
                ),
            )
            .await
            .unwrap()
    );

    assert!(
        fixture
            .repository
            .claim_task(&fixture.scope, fixture.object_id, task_id, "worker-b", 30)
            .await
            .unwrap()
            .is_none(),
        "a live Task lease excludes competing workers"
    );

    sqlx::query(
        "UPDATE object_tasks SET lease_until=now()-interval '1 second' WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid"
    )
    .bind(fixture.tenant_id.to_string())
    .bind(fixture.object_id.to_string())
    .bind(task_id.to_string())
    .execute(&fixture.pool)
    .await
    .unwrap();

    let reclaimed = fixture
        .repository
        .claim_task(&fixture.scope, fixture.object_id, task_id, "worker-b", 30)
        .await
        .unwrap()
        .expect("expired Task lease should be reclaimable");
    assert_eq!(reclaimed.fencing_token(), first.fencing_token() + 1);
    assert_eq!(reclaimed.task().version(), first.task().version() + 1);
    assert_eq!(reclaimed.checkpoint(), Some(&first_checkpoint));
    assert_eq!(reclaimed.next_step_index(), Some(1));

    assert!(
        !fixture
            .repository
            .heartbeat_task(
                &fixture.scope,
                fixture.object_id,
                task_id,
                "worker-a",
                first.fencing_token(),
                30
            )
            .await
            .unwrap(),
        "the previous owner cannot revive an expired lease"
    );

    let next_checkpoint = Checkpoint::new(
        task_id,
        fixture.second_invocation,
        2,
        1,
        serde_json::json!({"completed": 1}),
    );
    assert!(
        !fixture
            .repository
            .record_checkpoint_owned(
                &fixture.scope,
                TaskCheckpointWrite::new(
                    fixture.object_id,
                    task_id,
                    "worker-a",
                    first.fencing_token(),
                    reclaimed.task().version(),
                    &next_checkpoint,
                ),
            )
            .await
            .unwrap(),
        "the stale fencing token cannot advance Task progress"
    );

    assert!(
        fixture
            .repository
            .record_checkpoint_owned(
                &fixture.scope,
                TaskCheckpointWrite::new(
                    fixture.object_id,
                    task_id,
                    "worker-b",
                    reclaimed.fencing_token(),
                    reclaimed.task().version(),
                    &next_checkpoint,
                ),
            )
            .await
            .unwrap()
    );
    assert!(
        fixture
            .repository
            .heartbeat_task(
                &fixture.scope,
                fixture.object_id,
                task_id,
                "worker-b",
                reclaimed.fencing_token(),
                30
            )
            .await
            .unwrap()
    );
    fixture.pool.close().await;
}

#[tokio::test]
async fn task_scheduler_claims_distinct_eligible_tasks() {
    let fixture = setup().await;
    let first_task_id = TaskId::new();
    let second_task_id = TaskId::new();
    fixture
        .repository
        .create_task(
            &fixture.scope,
            fixture.object_id,
            &Task::new(first_task_id, fixture.tenant_id),
        )
        .await
        .unwrap();
    fixture
        .repository
        .create_task(
            &fixture.scope,
            fixture.object_id,
            &Task::new(second_task_id, fixture.tenant_id),
        )
        .await
        .unwrap();
    assert!(
        fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                first_task_id,
                0,
                fixture.first_invocation,
            )
            .await
            .unwrap()
    );
    assert!(
        fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                second_task_id,
                0,
                fixture.second_invocation,
            )
            .await
            .unwrap()
    );

    let (first, second) = tokio::join!(
        fixture
            .repository
            .claim_next_task(&fixture.scope, "scheduler-a", 30),
        fixture
            .repository
            .claim_next_task(&fixture.scope, "scheduler-b", 30),
    );
    let first = first.unwrap().expect("first scheduler should claim a Task");
    let second = second
        .unwrap()
        .expect("second scheduler should claim another Task");
    assert_ne!(first.task().id(), second.task().id());
    assert_eq!(first.object_id(), fixture.object_id);
    assert_eq!(second.object_id(), fixture.object_id);
    fixture.pool.close().await;
}

#[tokio::test]
async fn task_step_ledger_retries_started_work_with_same_key_and_skips_completed_steps() {
    let fixture = setup().await;
    let task_id = TaskId::new();
    fixture
        .repository
        .create_task(
            &fixture.scope,
            fixture.object_id,
            &Task::new(task_id, fixture.tenant_id),
        )
        .await
        .unwrap();
    fixture
        .repository
        .attach_invocation(
            &fixture.scope,
            fixture.object_id,
            task_id,
            0,
            fixture.first_invocation,
        )
        .await
        .unwrap();
    fixture
        .repository
        .attach_invocation(
            &fixture.scope,
            fixture.object_id,
            task_id,
            1,
            fixture.second_invocation,
        )
        .await
        .unwrap();

    let first_claim = fixture
        .repository
        .claim_task(
            &fixture.scope,
            fixture.object_id,
            task_id,
            "step-worker-a",
            30,
        )
        .await
        .unwrap()
        .expect("first worker claims Task");
    let first_invocation_claim = fixture
        .execution_store
        .claim_invocation(
            &fixture.scope,
            fixture.first_invocation,
            "invocation-worker-a",
            30,
        )
        .await
        .unwrap()
        .expect("first Invocation lease should be claimed");
    let identity = TaskStepIdentity::new(task_id, 0);
    let input_hash = [0x5a_u8; 32];
    let first_lease = TaskStepLease::new(
        &first_claim,
        "step-worker-a",
        fixture.first_invocation,
        "invocation-worker-a",
        first_invocation_claim.fencing_token(),
    );
    let started = fixture
        .repository
        .begin_step(
            &fixture.scope,
            TaskStepStartRequest {
                lease: first_lease.clone(),
                identity: identity.clone(),
                input_hash,
            },
        )
        .await
        .unwrap();
    let stable_key = match started {
        TaskStepStart::Execute { idempotency_key } => idempotency_key,
        other => panic!("new step should start execution, got {other:?}"),
    };
    assert_eq!(stable_key, identity.idempotency_key());

    let changed_input = fixture
        .repository
        .begin_step(
            &fixture.scope,
            TaskStepStartRequest {
                lease: first_lease,
                identity: identity.clone(),
                input_hash: [0x6b_u8; 32],
            },
        )
        .await;
    assert!(matches!(
        changed_input,
        Err(TaskRepositoryError::StepInputMismatch)
    ));

    // Simulate process death after the Started marker and an external side effect,
    // but before the Task checkpoint/Completed transaction.
    sqlx::query(
        "UPDATE object_tasks SET lease_until=now()-interval '1 second' WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid",
    )
    .bind(fixture.tenant_id.to_string())
    .bind(fixture.object_id.to_string())
    .bind(task_id.to_string())
    .execute(&fixture.pool)
    .await
    .unwrap();

    let reclaimed = fixture
        .repository
        .claim_task(
            &fixture.scope,
            fixture.object_id,
            task_id,
            "step-worker-b",
            30,
        )
        .await
        .unwrap()
        .expect("second worker reclaims expired Task");
    assert!(reclaimed.fencing_token() > first_claim.fencing_token());
    let second_invocation_claim = fixture
        .execution_store
        .claim_invocation(
            &fixture.scope,
            fixture.second_invocation,
            "invocation-worker-b",
            30,
        )
        .await
        .unwrap()
        .expect("second Invocation lease should be claimed");
    let second_lease = TaskStepLease::new(
        &reclaimed,
        "step-worker-b",
        fixture.second_invocation,
        "invocation-worker-b",
        second_invocation_claim.fencing_token(),
    );
    let resumed = fixture
        .repository
        .begin_step(
            &fixture.scope,
            TaskStepStartRequest {
                lease: second_lease.clone(),
                identity: identity.clone(),
                input_hash,
            },
        )
        .await
        .unwrap();
    match resumed {
        TaskStepStart::Execute { idempotency_key } => assert_eq!(idempotency_key, stable_key),
        other => panic!("Started step should resume with same key, got {other:?}"),
    }

    let checkpoint = Checkpoint::new(
        task_id,
        fixture.second_invocation,
        1,
        0,
        serde_json::json!({"step": "done"}),
    );

    // The Task lease alone is insufficient: an expired child Invocation lease
    // must also prevent the checkpoint/Completed commit.
    sqlx::query(
        "UPDATE object_invocations SET lease_until=now()-interval '1 second' WHERE tenant_id=$1::uuid AND id=$2::uuid",
    )
    .bind(fixture.tenant_id.to_string())
    .bind(fixture.second_invocation.to_string())
    .execute(&fixture.pool)
    .await
    .unwrap();
    assert!(
        !fixture
            .repository
            .complete_step(
                &fixture.scope,
                TaskStepCompletion {
                    lease: second_lease.clone(),
                    identity: identity.clone(),
                    input_hash,
                    checkpoint: checkpoint.clone(),
                    result: serde_json::json!({"output": "durable"}),
                },
            )
            .await
            .unwrap()
    );

    let reclaimed_invocation = fixture
        .execution_store
        .claim_invocation(
            &fixture.scope,
            fixture.second_invocation,
            "invocation-worker-b2",
            30,
        )
        .await
        .unwrap()
        .expect("expired Invocation lease should be reclaimed");
    let retry_claim = TaskLeaseClaim::new(
        fixture.object_id,
        reclaimed.task().clone(),
        reclaimed.checkpoint().cloned(),
        reclaimed.fencing_token(),
    );
    let second_lease = TaskStepLease::new(
        &retry_claim,
        "step-worker-b",
        fixture.second_invocation,
        "invocation-worker-b2",
        reclaimed_invocation.fencing_token(),
    );
    let retry_after_invocation_reclaim = fixture
        .repository
        .begin_step(
            &fixture.scope,
            TaskStepStartRequest {
                lease: second_lease.clone(),
                identity: identity.clone(),
                input_hash,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        retry_after_invocation_reclaim,
        TaskStepStart::Execute { .. }
    ));
    assert!(
        fixture
            .repository
            .complete_step(
                &fixture.scope,
                TaskStepCompletion {
                    lease: second_lease.clone(),
                    identity: identity.clone(),
                    input_hash,
                    checkpoint: checkpoint.clone(),
                    result: serde_json::json!({"output": "durable"}),
                },
            )
            .await
            .unwrap()
    );

    let persisted = fixture
        .repository
        .load_task(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap()
        .unwrap();
    let completed_claim = TaskLeaseClaim::new(
        fixture.object_id,
        persisted.clone(),
        Some(checkpoint.clone()),
        reclaimed.fencing_token(),
    );
    let refreshed_lease = TaskStepLease::new(
        &completed_claim,
        "step-worker-b",
        fixture.second_invocation,
        "invocation-worker-b2",
        reclaimed_invocation.fencing_token(),
    );
    let already_completed = fixture
        .repository
        .begin_step(
            &fixture.scope,
            TaskStepStartRequest {
                lease: refreshed_lease.clone(),
                identity,
                input_hash,
            },
        )
        .await
        .unwrap();
    match already_completed {
        TaskStepStart::AlreadyCompleted {
            checkpoint: stored,
            result,
        } => {
            assert_eq!(stored, checkpoint);
            assert_eq!(result, serde_json::json!({"output": "durable"}));
        }
        other => panic!("completed step must be skipped, got {other:?}"),
    }

    let next_step = fixture
        .repository
        .begin_step(
            &fixture.scope,
            TaskStepStartRequest {
                lease: refreshed_lease,
                identity: TaskStepIdentity::new(task_id, 1),
                input_hash: [0x7c_u8; 32],
            },
        )
        .await
        .unwrap();
    assert!(matches!(next_step, TaskStepStart::Execute { .. }));
    let history = fixture
        .repository
        .list_checkpoints(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap();
    assert_eq!(history, vec![checkpoint]);
    fixture.pool.close().await;
}

/// M4 acceptance T-26: durable Task and Checkpoint state is recovered by a
/// fresh worker-side pool/repository after the previous worker has stopped.
#[tokio::test]
async fn m4_acceptance_task_and_checkpoint_survive_worker_restart() {
    let fixture = setup().await;
    let task_id = TaskId::new();
    fixture
        .repository
        .create_task(
            &fixture.scope,
            fixture.object_id,
            &Task::new(task_id, fixture.tenant_id),
        )
        .await
        .unwrap();
    assert!(
        fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                task_id,
                0,
                fixture.first_invocation,
            )
            .await
            .unwrap()
    );

    let first_claim = fixture
        .repository
        .claim_task(
            &fixture.scope,
            fixture.object_id,
            task_id,
            "m4-worker-before-restart",
            30,
        )
        .await
        .unwrap()
        .expect("first worker should claim the Task");
    let checkpoint = Checkpoint::new(
        task_id,
        fixture.first_invocation,
        1,
        0,
        serde_json::json!({"accepted_step": 0, "durable": true}),
    );
    assert!(
        fixture
            .repository
            .record_checkpoint_owned(
                &fixture.scope,
                TaskCheckpointWrite::new(
                    fixture.object_id,
                    task_id,
                    "m4-worker-before-restart",
                    first_claim.fencing_token(),
                    first_claim.task().version(),
                    &checkpoint,
                ),
            )
            .await
            .unwrap()
    );

    // Stop the first worker's entire connection pool. The new repository below
    // gets a fresh pool and fresh signing context, as a restarted process would.
    fixture.pool.close().await;

    let restored_pool = common::connect().await;
    let restored_context = common::signed_context(&restored_pool).await;
    let restored_repository = TaskRepository::new(restored_context);
    let restored_task = restored_repository
        .load_task(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap()
        .expect("Task must survive worker restart");
    assert_eq!(restored_task.last_checkpoint_sequence(), 1);
    assert_eq!(restored_task.last_step_index(), Some(0));

    let history = restored_repository
        .list_checkpoints(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap();
    assert_eq!(history, vec![checkpoint.clone()]);

    // Reclaim the expired worker lease and verify the scheduler restores the
    // same committed checkpoint rather than restarting from step zero.
    sqlx::query(
        "UPDATE object_tasks SET lease_until=now()-interval '1 second' WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid",
    )
    .bind(fixture.tenant_id.to_string())
    .bind(fixture.object_id.to_string())
    .bind(task_id.to_string())
    .execute(&restored_pool)
    .await
    .unwrap();
    let resumed = restored_repository
        .claim_task(
            &fixture.scope,
            fixture.object_id,
            task_id,
            "m4-worker-after-restart",
            30,
        )
        .await
        .unwrap()
        .expect("restarted worker should reclaim the expired Task");
    assert!(resumed.fencing_token() > first_claim.fencing_token());
    assert_eq!(resumed.checkpoint(), Some(&checkpoint));
    assert_eq!(resumed.task().last_step_index(), Some(0));
    restored_pool.close().await;
}

/// M4 acceptance concurrency case: independent PostgreSQL pools racing for
/// one Task must produce exactly one live Task lease.
#[tokio::test]
async fn m4_acceptance_competing_workers_claim_one_task_exclusively() {
    let fixture = setup().await;
    let task_id = TaskId::new();
    fixture
        .repository
        .create_task(
            &fixture.scope,
            fixture.object_id,
            &Task::new(task_id, fixture.tenant_id),
        )
        .await
        .unwrap();
    assert!(
        fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                task_id,
                0,
                fixture.first_invocation,
            )
            .await
            .unwrap()
    );

    let competing_pool = common::connect().await;
    let competing_context = common::signed_context(&competing_pool).await;
    let competing_repository = TaskRepository::new(competing_context);
    let (first, second) = tokio::join!(
        fixture.repository.claim_task(
            &fixture.scope,
            fixture.object_id,
            task_id,
            "m4-competing-worker-a",
            30,
        ),
        competing_repository.claim_task(
            &fixture.scope,
            fixture.object_id,
            task_id,
            "m4-competing-worker-b",
            30,
        ),
    );
    let first = first.unwrap();
    let second = second.unwrap();
    assert_ne!(
        first.is_some(),
        second.is_some(),
        "exactly one independent worker may own the Task lease"
    );
    fixture.pool.close().await;
    competing_pool.close().await;
}


async fn create_worker_task(fixture: &Fixture, task_id: TaskId) {
    fixture
        .repository
        .create_task(
            &fixture.scope,
            fixture.object_id,
            &Task::new(task_id, fixture.tenant_id),
        )
        .await
        .unwrap();
    assert!(
        fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                task_id,
                0,
                fixture.first_invocation,
            )
            .await
            .unwrap()
    );
    assert!(
        fixture
            .repository
            .attach_invocation(
                &fixture.scope,
                fixture.object_id,
                task_id,
                1,
                fixture.second_invocation,
            )
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn task_worker_execute_step_retries_started_handler_with_same_key_across_invocations() {
    let fixture = setup().await;
    let task_id = TaskId::new();
    create_worker_task(&fixture, task_id).await;

    let first_worker = TaskWorker::new(
        fixture.repository.clone(),
        TaskWorkerConfig::new("task-worker-a", 30).unwrap(),
    );
    let mut first_scheduled = first_worker
        .claim(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap()
        .unwrap();
    let first_invocation_claim = fixture
        .execution_store
        .claim_invocation(
            &fixture.scope,
            fixture.first_invocation,
            "invocation-worker-a",
            30,
        )
        .await
        .unwrap()
        .unwrap();
    let first_proof = InvocationLeaseProof::new(
        fixture.first_invocation,
        "invocation-worker-a",
        first_invocation_claim.fencing_token(),
    );

    let input_hash = [0x39_u8; 32];
    let mut first_key = None;
    let failed = first_worker
        .execute_step(
            &fixture.scope,
            &mut first_scheduled,
            first_proof,
            input_hash,
            |key| {
                first_key = Some(key.to_owned());
                async { Err(std::io::Error::other("simulated handler interruption")) }
            },
        )
        .await;
    assert!(matches!(failed, Err(TaskStepWorkerError::Handler(_))));
    let stable_key = first_key.expect("handler must receive the stable key");
    assert_eq!(stable_key, format!("qembed:task:{task_id}:step:0"));
    assert_eq!(first_scheduled.next_step_index(), Some(0));

    // The first worker stopped after the durable Started marker. Reclaim the
    // Task with a new fencing token and continue through a second Invocation.
    sqlx::query(
        "UPDATE object_tasks SET lease_until=now()-interval '1 second' WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid",
    )
    .bind(fixture.tenant_id.to_string())
    .bind(fixture.object_id.to_string())
    .bind(task_id.to_string())
    .execute(&fixture.pool)
    .await
    .unwrap();

    let second_worker = TaskWorker::new(
        fixture.repository.clone(),
        TaskWorkerConfig::new("task-worker-b", 30).unwrap(),
    );
    let mut second_scheduled = second_worker
        .claim(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap()
        .unwrap();
    let second_invocation_claim = fixture
        .execution_store
        .claim_invocation(
            &fixture.scope,
            fixture.second_invocation,
            "invocation-worker-b",
            30,
        )
        .await
        .unwrap()
        .unwrap();
    let second_proof = InvocationLeaseProof::new(
        fixture.second_invocation,
        "invocation-worker-b",
        second_invocation_claim.fencing_token(),
    );

    let mut retry_key = None;
    let outcome = second_worker
        .execute_step(
            &fixture.scope,
            &mut second_scheduled,
            second_proof,
            input_hash,
            |key| {
                retry_key = Some(key.to_owned());
                async { Ok(serde_json::json!({"completed": true})) }
            },
        )
        .await
        .unwrap();
    assert_eq!(retry_key.as_deref(), Some(stable_key.as_str()));
    assert!(matches!(outcome, TaskStepOutcome::Executed { .. }));
    assert_eq!(second_scheduled.next_step_index(), Some(1));

    let persisted = fixture
        .repository
        .load_task(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.last_step_index(), Some(0));
    assert_eq!(
        fixture
            .repository
            .list_checkpoints(&fixture.scope, fixture.object_id, task_id)
            .await
            .unwrap()
            .len(),
        1
    );
    fixture.pool.close().await;
}

#[tokio::test]
async fn task_worker_execute_step_skips_handler_for_already_completed_ledger_entry() {
    let fixture = setup().await;
    let task_id = TaskId::new();
    create_worker_task(&fixture, task_id).await;

    let worker = TaskWorker::new(
        fixture.repository.clone(),
        TaskWorkerConfig::new("already-completed-worker", 30).unwrap(),
    );
    let mut scheduled = worker
        .claim(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap()
        .unwrap();
    let invocation_claim = fixture
        .execution_store
        .claim_invocation(
            &fixture.scope,
            fixture.first_invocation,
            "already-completed-invocation",
            30,
        )
        .await
        .unwrap()
        .unwrap();
    let proof = InvocationLeaseProof::new(
        fixture.first_invocation,
        "already-completed-invocation",
        invocation_claim.fencing_token(),
    );
    let identity = TaskStepIdentity::new(task_id, 0);
    let input_hash = [0x41_u8; 32];
    let lease = TaskStepLease::new(
        &fixture
            .repository
            .claim_task(
                &fixture.scope,
                fixture.object_id,
                task_id,
                "already-completed-worker",
                30,
            )
            .await
            .unwrap()
            .unwrap(),
        "already-completed-worker",
        fixture.first_invocation,
        "already-completed-invocation",
        invocation_claim.fencing_token(),
    );

    let started = fixture
        .repository
        .begin_step(
            &fixture.scope,
            TaskStepStartRequest {
                lease,
                identity,
                input_hash,
            },
        )
        .await
        .unwrap();
    assert!(matches!(started, TaskStepStart::Execute { .. }));

    // Seed the durable Completed result independently of the Task cursor. This
    // isolates the worker's AlreadyCompleted branch; the normal successful
    // completion path advances both atomically and therefore resumes at step 1.
    let checkpoint = Checkpoint::new(
        task_id,
        fixture.first_invocation,
        1,
        0,
        serde_json::json!({"seeded_completed": true}),
    );
    sqlx::query(
        "INSERT INTO task_checkpoints (tenant_id,object_id,task_id,invocation_id,sequence,step_index,state) VALUES ($1::uuid,$2::uuid,$3::uuid,$4::uuid,1,0,$5)",
    )
    .bind(fixture.tenant_id.to_string())
    .bind(fixture.object_id.to_string())
    .bind(task_id.to_string())
    .bind(fixture.first_invocation.to_string())
    .bind(checkpoint.state().clone())
    .execute(&fixture.pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE task_step_executions SET status='Completed',result=$1,completed_step_index=0,completed_at=now() WHERE tenant_id=$2::uuid AND object_id=$3::uuid AND task_id=$4::uuid AND step_index=0",
    )
    .bind(serde_json::json!({"stored_result": true}))
    .bind(fixture.tenant_id.to_string())
    .bind(fixture.object_id.to_string())
    .bind(task_id.to_string())
    .execute(&fixture.pool)
    .await
    .unwrap();

    let mut handler_called = false;
    let outcome = worker
        .execute_step(
            &fixture.scope,
            &mut scheduled,
            proof,
            input_hash,
            |_key| {
                handler_called = true;
                async { Ok(serde_json::json!({"unexpected": true})) }
            },
        )
        .await
        .unwrap();
    assert!(!handler_called, "AlreadyCompleted must suppress handler I/O");
    assert!(matches!(
        outcome,
        TaskStepOutcome::AlreadyCompleted { ref checkpoint: stored, ref result }
            if stored == &checkpoint && result == &serde_json::json!({"stored_result": true})
    ));
    assert_eq!(scheduled.next_step_index(), Some(0));
    fixture.pool.close().await;
}

async fn assert_task_worker_lease_loss(
    expire_task_lease: bool,
    expire_invocation_lease: bool,
) {
    let fixture = setup().await;
    let task_id = TaskId::new();
    create_worker_task(&fixture, task_id).await;
    let worker = TaskWorker::new(
        fixture.repository.clone(),
        TaskWorkerConfig::new("lease-loss-worker", 30).unwrap(),
    );
    let mut scheduled = worker
        .claim(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap()
        .unwrap();
    let invocation_claim = fixture
        .execution_store
        .claim_invocation(
            &fixture.scope,
            fixture.first_invocation,
            "lease-loss-invocation",
            30,
        )
        .await
        .unwrap()
        .unwrap();
    let proof = InvocationLeaseProof::new(
        fixture.first_invocation,
        "lease-loss-invocation",
        invocation_claim.fencing_token(),
    );
    let pool = fixture.pool.clone();
    let tenant_id = fixture.tenant_id;
    let object_id = fixture.object_id;
    let invocation_id = fixture.first_invocation;
    let result = worker
        .execute_step(
            &fixture.scope,
            &mut scheduled,
            proof,
            [0x52_u8; 32],
            move |_key| async move {
                if expire_task_lease {
                    sqlx::query("UPDATE object_tasks SET lease_until=now()-interval '1 second' WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid")
                        .bind(tenant_id.to_string())
                        .bind(object_id.to_string())
                        .bind(task_id.to_string())
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                if expire_invocation_lease {
                    sqlx::query("UPDATE object_invocations SET lease_until=now()-interval '1 second' WHERE tenant_id=$1::uuid AND id=$2::uuid")
                        .bind(tenant_id.to_string())
                        .bind(invocation_id.to_string())
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                Ok(serde_json::json!({"handler_ran": true}))
            },
        )
        .await;
    assert!(matches!(result, Err(TaskStepWorkerError::LeaseLost)));
    assert_eq!(scheduled.next_step_index(), Some(0));
    let persisted = fixture
        .repository
        .load_task(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.last_step_index(), None);
    assert!(fixture
        .repository
        .list_checkpoints(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap()
        .is_empty());
    let ledger_status: String = sqlx::query_scalar(
        "SELECT status FROM task_step_executions WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND task_id=$3::uuid AND step_index=0",
    )
    .bind(fixture.tenant_id.to_string())
    .bind(fixture.object_id.to_string())
    .bind(task_id.to_string())
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(ledger_status, "Started");
    fixture.pool.close().await;
}

#[tokio::test]
async fn task_worker_execute_step_does_not_advance_after_task_lease_loss() {
    assert_task_worker_lease_loss(true, false).await;
}

#[tokio::test]
async fn task_worker_execute_step_does_not_advance_after_invocation_lease_loss() {
    assert_task_worker_lease_loss(false, true).await;
}

#[tokio::test]
async fn task_repository_complete_step_rolls_back_cursor_checkpoint_and_ledger_on_database_failure() {
    let fixture = setup().await;
    let task_id = TaskId::new();
    create_worker_task(&fixture, task_id).await;
    let task_claim = fixture
        .repository
        .claim_task(
            &fixture.scope,
            fixture.object_id,
            task_id,
            "atomicity-worker",
            30,
        )
        .await
        .unwrap()
        .unwrap();
    let invocation_claim = fixture
        .execution_store
        .claim_invocation(
            &fixture.scope,
            fixture.first_invocation,
            "atomicity-invocation",
            30,
        )
        .await
        .unwrap()
        .unwrap();
    let lease = TaskStepLease::new(
        &task_claim,
        "atomicity-worker",
        fixture.first_invocation,
        "atomicity-invocation",
        invocation_claim.fencing_token(),
    );
    let identity = TaskStepIdentity::new(task_id, 0);
    let input_hash = [0x63_u8; 32];
    assert!(matches!(
        fixture
            .repository
            .begin_step(
                &fixture.scope,
                TaskStepStartRequest {
                    lease: lease.clone(),
                    identity: identity.clone(),
                    input_hash,
                },
            )
            .await
            .unwrap(),
        TaskStepStart::Execute { .. }
    ));

    let before_version: i64 = sqlx::query_scalar(
        "SELECT version FROM object_tasks WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid",
    )
    .bind(fixture.tenant_id.to_string())
    .bind(fixture.object_id.to_string())
    .bind(task_id.to_string())
    .fetch_one(&fixture.pool)
    .await
    .unwrap();

    sqlx::query(
        "CREATE OR REPLACE FUNCTION public.rust099_reject_checkpoint_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'RUST-099 injected checkpoint insert failure'; END $$",
    )
    .execute(&fixture.pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TRIGGER rust099_reject_checkpoint_insert BEFORE INSERT ON task_checkpoints FOR EACH ROW EXECUTE FUNCTION public.rust099_reject_checkpoint_insert()",
    )
    .execute(&fixture.pool)
    .await
    .unwrap();

    let checkpoint = Checkpoint::new(
        task_id,
        fixture.first_invocation,
        1,
        0,
        serde_json::json!({"atomic": true}),
    );
    let error = fixture
        .repository
        .complete_step(
            &fixture.scope,
            TaskStepCompletion {
                lease,
                identity,
                input_hash,
                checkpoint,
                result: serde_json::json!({"result": "must rollback"}),
            },
        )
        .await
        .expect_err("test trigger must abort complete_step after the cursor UPDATE");
    assert!(error.to_string().contains("RUST-099 injected checkpoint insert failure"));

    sqlx::query("DROP TRIGGER rust099_reject_checkpoint_insert ON task_checkpoints")
        .execute(&fixture.pool)
        .await
        .unwrap();
    sqlx::query("DROP FUNCTION public.rust099_reject_checkpoint_insert()")
        .execute(&fixture.pool)
        .await
        .unwrap();

    // Read through fresh repository transactions after the failed transaction.
    let persisted = fixture
        .repository
        .load_task(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(persisted.version(), u64::try_from(before_version).unwrap());
    assert_eq!(persisted.last_checkpoint_sequence(), 0);
    assert_eq!(persisted.last_step_index(), None);
    assert!(fixture
        .repository
        .list_checkpoints(&fixture.scope, fixture.object_id, task_id)
        .await
        .unwrap()
        .is_empty());
    let ledger_status: String = sqlx::query_scalar(
        "SELECT status FROM task_step_executions WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND task_id=$3::uuid AND step_index=0",
    )
    .bind(fixture.tenant_id.to_string())
    .bind(fixture.object_id.to_string())
    .bind(task_id.to_string())
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(ledger_status, "Started");
    fixture.pool.close().await;
}
