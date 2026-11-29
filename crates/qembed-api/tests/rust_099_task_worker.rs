#[allow(dead_code)]
mod support;

use qembed_domain::ids::{
    CallerId, InvocationId, ObjectId, ObjectVersionId, SnapshotId, TaskId, TenantId, TraceId,
};
use qembed_domain::invocation_lease::InvocationLeaseStore;
use qembed_domain::object::Object;
use qembed_domain::object_version::ObjectVersion;
use qembed_domain::scope::Scope;
use qembed_domain::snapshot::SnapshotBuilder;
use qembed_domain::task::Task;
use qembed_domain::task_step::InvocationLeaseProof;
use qembed_domain::test_support::scope_for_tenant;
use qembed_runtime::task_worker::{
    TaskStepOutcome, TaskStepWorkerError, TaskWorker, TaskWorkerConfig,
};
use qembed_store::{
    PgPoolConfig, connect_pool, invocation_worker::PgExecutionStore,
    object_repository::ObjectRepository, run_migrations, task_repository::TaskRepository,
};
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
    let database_url =
        std::env::var("DATABASE_URL").expect("DATABASE_URL must be set by PostgreSQL CI");
    let pool = connect_pool(&database_url, PgPoolConfig::default())
        .await
        .expect("PostgreSQL test database should accept connections");
    run_migrations(&pool).await.expect("migrations should run");
    let context = support::signed_context(&pool).await;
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
        br#"{"task_worker_fixture":true}"#.to_vec(),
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
    .bind([9_u8; 32].as_slice())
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
async fn task_worker_retries_started_handler_with_same_key_across_invocations() {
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
                async {
                    Ok::<serde_json::Value, std::io::Error>(serde_json::json!({"completed": true}))
                }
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
async fn task_worker_resume_does_not_reinvoke_a_completed_step() {
    let fixture = setup().await;
    let task_id = TaskId::new();
    create_worker_task(&fixture, task_id).await;

    let worker = TaskWorker::new(
        fixture.repository.clone(),
        TaskWorkerConfig::new("resume-worker", 30).unwrap(),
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
            "resume-invocation",
            30,
        )
        .await
        .unwrap()
        .unwrap();
    let proof = InvocationLeaseProof::new(
        fixture.first_invocation,
        "resume-invocation",
        invocation_claim.fencing_token(),
    );

    let mut handled_keys = Vec::new();
    let first = worker
        .execute_step(
            &fixture.scope,
            &mut scheduled,
            proof.clone(),
            [0x41_u8; 32],
            |key| {
                handled_keys.push(key.to_owned());
                async { Ok::<serde_json::Value, std::io::Error>(serde_json::json!({"step": 0})) }
            },
        )
        .await
        .unwrap();
    assert!(matches!(first, TaskStepOutcome::Executed { .. }));
    assert_eq!(scheduled.next_step_index(), Some(1));

    let second = worker
        .execute_step(
            &fixture.scope,
            &mut scheduled,
            proof,
            [0x42_u8; 32],
            |key| {
                handled_keys.push(key.to_owned());
                async { Ok::<serde_json::Value, std::io::Error>(serde_json::json!({"step": 1})) }
            },
        )
        .await
        .unwrap();
    assert!(matches!(second, TaskStepOutcome::Executed { .. }));
    assert_eq!(
        handled_keys,
        vec![
            format!("qembed:task:{task_id}:step:0"),
            format!("qembed:task:{task_id}:step:1"),
        ],
        "a completed step must never be sent to the handler again"
    );
    assert_eq!(scheduled.next_step_index(), Some(2));
    fixture.pool.close().await;
}

async fn assert_task_worker_lease_loss(expire_task_lease: bool, expire_invocation_lease: bool) {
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
                Ok::<serde_json::Value, std::io::Error>(serde_json::json!({"handler_ran": true}))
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
    assert!(
        fixture
            .repository
            .list_checkpoints(&fixture.scope, fixture.object_id, task_id)
            .await
            .unwrap()
            .is_empty()
    );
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
async fn task_worker_does_not_advance_after_task_lease_loss() {
    assert_task_worker_lease_loss(true, false).await;
}

#[tokio::test]
async fn task_worker_does_not_advance_after_invocation_lease_loss() {
    assert_task_worker_lease_loss(false, true).await;
}
