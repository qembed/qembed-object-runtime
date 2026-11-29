//! PostgreSQL repository for long-lived Tasks and immutable Checkpoints.

use std::fmt;
use std::str::FromStr;

use qembed_domain::ids::{InvocationId, ObjectId, TaskId, TenantId};
use qembed_domain::scope::Scope;
use qembed_domain::task::{Checkpoint, Task, TaskError, TaskStatus};
use qembed_domain::task_lease::{TaskCheckpointWrite, TaskLeaseClaim, TaskLeaseStore};
use qembed_domain::task_step::{
    TaskStepCompletion, TaskStepStart, TaskStepStartRequest, TaskStepStore,
};
use serde_json::Value;
use sqlx::{PgConnection, Row};

use crate::{ContextTransactionError, PgContext};

#[derive(Clone)]
pub struct TaskRepository {
    context: PgContext,
}

impl TaskRepository {
    #[must_use]
    pub fn new(context: PgContext) -> Self {
        Self { context }
    }

    /// Creates an empty Pending Task under the supplied Object and trusted Scope.
    pub async fn create_task(
        &self,
        scope: &Scope,
        object_id: ObjectId,
        task: &Task,
    ) -> Result<(), TaskRepositoryError> {
        validate_scope(scope, task.tenant_id())?;
        if task.status() != TaskStatus::Pending
            || task.version() != 0
            || !task.invocation_ids().is_empty()
            || task.last_checkpoint_sequence() != 0
            || task.last_step_index().is_some()
        {
            return Err(TaskRepositoryError::InvalidRequestedState(
                "new Task must be Pending, version zero, and have no children or checkpoints",
            ));
        }

        let mut transaction = self.context.begin_principal(scope).await?;
        sqlx::query(
            "INSERT INTO object_tasks (id, tenant_id, object_id, status, version, last_checkpoint_sequence, last_step_index) VALUES ($1::uuid, $2::uuid, $3::uuid, 'Pending', 0, 0, NULL)",
        )
        .bind(task.id().to_string())
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .execute(transaction.connection())
        .await?;
        transaction.commit().await?;
        Ok(())
    }

    /// Loads the Task and its child Invocation IDs from one tenant transaction.
    pub async fn load_task(
        &self,
        scope: &Scope,
        object_id: ObjectId,
        task_id: TaskId,
    ) -> Result<Option<Task>, TaskRepositoryError> {
        let mut transaction = self.context.begin_principal(scope).await?;
        let task = load_task_in_transaction(
            transaction.connection(),
            scope.tenant_id(),
            object_id,
            task_id,
        )
        .await?;
        transaction.commit().await?;
        Ok(task)
    }

    /// Applies one valid Task lifecycle transition using optimistic version CAS.
    ///
    /// Returns false when the row is missing or its version has changed.
    pub async fn transition_task(
        &self,
        scope: &Scope,
        object_id: ObjectId,
        task_id: TaskId,
        expected_version: u64,
        next_status: TaskStatus,
    ) -> Result<bool, TaskRepositoryError> {
        let mut transaction = self.context.begin_principal(scope).await?;
        let current = sqlx::query(
            "SELECT status, version FROM object_tasks WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid FOR UPDATE",
        )
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(task_id.to_string())
        .fetch_optional(transaction.connection())
        .await?;
        let Some(current) = current else {
            transaction.rollback().await?;
            return Ok(false);
        };
        let current_status = parse_task_status(&current.try_get::<String, _>("status")?)?;
        let current_version = u64::try_from(current.try_get::<i64, _>("version")?)
            .map_err(|_| TaskRepositoryError::InvalidPersistedValue("Task version"))?;
        if current_version != expected_version {
            transaction.rollback().await?;
            return Ok(false);
        }
        if !current_status.can_transition_to(next_status) {
            transaction.rollback().await?;
            return Err(TaskRepositoryError::Domain(TaskError::InvalidTransition {
                from: current_status,
                to: next_status,
            }));
        }

        let result = sqlx::query(
            "UPDATE object_tasks SET status=$1, version=version+1 WHERE tenant_id=$2::uuid AND object_id=$3::uuid AND id=$4::uuid AND version=$5",
        )
        .bind(task_status_name(next_status))
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(task_id.to_string())
        .bind(to_i64(expected_version, "expected Task version")?)
        .execute(transaction.connection())
        .await?;
        transaction.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    /// Attaches a child Invocation exactly once and advances the Task version.
    ///
    /// The composite foreign key enforces that Task and Invocation belong to the
    /// same tenant and Object. The transaction rolls back the attachment if CAS
    /// loses a race with another Task mutation.
    pub async fn attach_invocation(
        &self,
        scope: &Scope,
        object_id: ObjectId,
        task_id: TaskId,
        expected_version: u64,
        invocation_id: InvocationId,
    ) -> Result<bool, TaskRepositoryError> {
        let mut transaction = self.context.begin_principal(scope).await?;
        let inserted = sqlx::query(
            "INSERT INTO task_invocations (tenant_id, object_id, task_id, invocation_id) SELECT $1::uuid, $2::uuid, $3::uuid, $4::uuid WHERE EXISTS (SELECT 1 FROM object_tasks WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid AND status NOT IN ('Completed','Failed','Cancelled')) AND EXISTS (SELECT 1 FROM object_invocations WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$4::uuid)",
        )
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(task_id.to_string())
        .bind(invocation_id.to_string())
        .execute(transaction.connection())
        .await
        .map_err(map_duplicate_invocation)?;
        if inserted.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(false);
        }

        let advanced = sqlx::query(
            "UPDATE object_tasks SET version=version+1 WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid AND version=$4 AND status NOT IN ('Completed','Failed','Cancelled')",
        )
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(task_id.to_string())
        .bind(to_i64(expected_version, "expected Task version")?)
        .execute(transaction.connection())
        .await?;
        if advanced.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(false);
        }

        transaction.commit().await?;
        Ok(true)
    }

    /// Persists the next Task-wide checkpoint atomically with its cursor/version.
    ///
    /// The checkpoint is accepted only for a Running Task, the expected Task
    /// version, the exact next sequence/step, and an already-attached Invocation.
    pub async fn record_checkpoint(
        &self,
        scope: &Scope,
        object_id: ObjectId,
        expected_version: u64,
        checkpoint: &Checkpoint,
    ) -> Result<bool, TaskRepositoryError> {
        let mut transaction = self.context.begin_principal(scope).await?;
        let task_id = checkpoint.task_id();
        let sequence = to_i64(checkpoint.sequence(), "checkpoint sequence")?;
        let step_index = i32::try_from(checkpoint.step_index()).map_err(|_| {
            TaskRepositoryError::InvalidRequestedState(
                "checkpoint step index exceeds PostgreSQL INTEGER",
            )
        })?;
        let state = checkpoint.state().clone();

        let updated = sqlx::query(
            "UPDATE object_tasks SET version=version+1, last_checkpoint_sequence=$1, last_step_index=$2, checkpoint=$3 WHERE tenant_id=$4::uuid AND object_id=$5::uuid AND id=$6::uuid AND version=$7 AND status='Running' AND last_checkpoint_sequence=$1-1 AND last_step_index IS NOT DISTINCT FROM CASE WHEN $2=0 THEN NULL ELSE $2-1 END AND EXISTS (SELECT 1 FROM task_invocations ti WHERE ti.tenant_id=$4::uuid AND ti.object_id=$5::uuid AND ti.task_id=$6::uuid AND ti.invocation_id=$8::uuid)",
        )
        .bind(sequence)
        .bind(step_index)
        .bind(state.clone())
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(task_id.to_string())
        .bind(to_i64(expected_version, "expected Task version")?)
        .bind(checkpoint.invocation_id().to_string())
        .execute(transaction.connection())
        .await?;

        if updated.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(false);
        }

        sqlx::query(
            "INSERT INTO task_checkpoints (tenant_id, object_id, task_id, invocation_id, sequence, step_index, state) VALUES ($1::uuid, $2::uuid, $3::uuid, $4::uuid, $5, $6, $7)",
        )
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(task_id.to_string())
        .bind(checkpoint.invocation_id().to_string())
        .bind(sequence)
        .bind(step_index)
        .bind(state)
        .execute(transaction.connection())
        .await?;

        transaction.commit().await?;
        Ok(true)
    }

    /// Returns immutable checkpoint history in sequence order.
    pub async fn list_checkpoints(
        &self,
        scope: &Scope,
        object_id: ObjectId,
        task_id: TaskId,
    ) -> Result<Vec<Checkpoint>, TaskRepositoryError> {
        let mut transaction = self.context.begin_principal(scope).await?;
        let rows = sqlx::query(
            "SELECT invocation_id::text, sequence, step_index, state FROM task_checkpoints WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND task_id=$3::uuid ORDER BY sequence",
        )
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(task_id.to_string())
        .fetch_all(transaction.connection())
        .await?;

        let mut checkpoints = Vec::with_capacity(rows.len());
        for row in rows {
            let invocation_id = parse_id::<InvocationId>(
                &row.try_get::<String, _>("invocation_id")?,
                "checkpoint invocation_id",
            )?;
            let sequence = u64::try_from(row.try_get::<i64, _>("sequence")?)
                .map_err(|_| TaskRepositoryError::InvalidPersistedValue("checkpoint sequence"))?;
            let step_index = u32::try_from(row.try_get::<i32, _>("step_index")?)
                .map_err(|_| TaskRepositoryError::InvalidPersistedValue("checkpoint step_index"))?;
            let state: Value = row.try_get("state")?;
            checkpoints.push(Checkpoint::new(
                task_id,
                invocation_id,
                sequence,
                step_index,
                state,
            ));
        }

        transaction.commit().await?;
        Ok(checkpoints)
    }
}

impl TaskLeaseStore for TaskRepository {
    type Error = TaskRepositoryError;

    async fn claim_task(
        &self,
        scope: &Scope,
        object_id: ObjectId,
        task_id: TaskId,
        owner: &str,
        lease_seconds: u32,
    ) -> Result<Option<TaskLeaseClaim>, Self::Error> {
        validate_task_lease_request(owner, lease_seconds)?;
        let mut transaction = self.context.begin_principal(scope).await?;
        let claimed = sqlx::query(
            "UPDATE object_tasks SET status=CASE WHEN status IN ('Pending','Waiting') THEN 'Running' ELSE status END, version=CASE WHEN status IN ('Pending','Waiting') THEN version+1 ELSE version END, lease_owner=$4, lease_until=now()+make_interval(secs => $5::double precision), fencing_token=CASE WHEN lease_owner IS NULL THEN fencing_token ELSE fencing_token+1 END WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid AND status IN ('Pending','Running','Waiting') AND ((lease_owner IS NULL AND lease_until IS NULL) OR lease_until < now()) AND EXISTS (SELECT 1 FROM task_invocations ti WHERE ti.tenant_id=$1::uuid AND ti.object_id=$2::uuid AND ti.task_id=$3::uuid) RETURNING fencing_token"
        )
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(task_id.to_string())
        .bind(owner)
        .bind(f64::from(lease_seconds))
        .fetch_optional(transaction.connection())
        .await?;
        let Some(claimed) = claimed else {
            transaction.rollback().await?;
            return Ok(None);
        };
        let fencing_token = u64::try_from(claimed.try_get::<i64, _>("fencing_token")?)
            .map_err(|_| TaskRepositoryError::InvalidPersistedValue("Task fencing token"))?;
        let task = load_task_in_transaction(
            transaction.connection(),
            scope.tenant_id(),
            object_id,
            task_id,
        )
        .await?
        .ok_or(TaskRepositoryError::InvalidPersistedValue("claimed Task"))?;
        let checkpoint_row = sqlx::query(
            "SELECT invocation_id::text, sequence, step_index, state FROM task_checkpoints WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND task_id=$3::uuid ORDER BY sequence DESC LIMIT 1"
        )
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(task_id.to_string())
        .fetch_optional(transaction.connection())
        .await?;
        let checkpoint = checkpoint_row
            .map(|row| {
                let invocation_id = parse_id::<InvocationId>(
                    &row.try_get::<String, _>("invocation_id")?,
                    "checkpoint invocation_id",
                )?;
                let sequence = u64::try_from(row.try_get::<i64, _>("sequence")?).map_err(|_| {
                    TaskRepositoryError::InvalidPersistedValue("checkpoint sequence")
                })?;
                let step_index =
                    u32::try_from(row.try_get::<i32, _>("step_index")?).map_err(|_| {
                        TaskRepositoryError::InvalidPersistedValue("checkpoint step_index")
                    })?;
                let state: Value = row.try_get("state")?;
                Ok::<_, TaskRepositoryError>(Checkpoint::new(
                    task_id,
                    invocation_id,
                    sequence,
                    step_index,
                    state,
                ))
            })
            .transpose()?;
        transaction.commit().await?;
        Ok(Some(TaskLeaseClaim::new(
            object_id,
            task,
            checkpoint,
            fencing_token,
        )))
    }

    async fn claim_next_task(
        &self,
        scope: &Scope,
        owner: &str,
        lease_seconds: u32,
    ) -> Result<Option<TaskLeaseClaim>, Self::Error> {
        validate_task_lease_request(owner, lease_seconds)?;
        let mut transaction = self.context.begin_principal(scope).await?;
        let claimed = sqlx::query(
            "WITH candidate AS (SELECT tenant_id, object_id, id FROM object_tasks WHERE tenant_id=$1::uuid AND status IN ('Pending','Running','Waiting') AND ((lease_owner IS NULL AND lease_until IS NULL) OR lease_until < now()) AND EXISTS (SELECT 1 FROM task_invocations ti WHERE ti.tenant_id=object_tasks.tenant_id AND ti.object_id=object_tasks.object_id AND ti.task_id=object_tasks.id) ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED) UPDATE object_tasks AS task SET status=CASE WHEN task.status IN ('Pending','Waiting') THEN 'Running' ELSE task.status END, version=CASE WHEN task.status IN ('Pending','Waiting') THEN task.version+1 ELSE task.version END, lease_owner=$2, lease_until=now()+make_interval(secs => $3::double precision), fencing_token=CASE WHEN task.lease_owner IS NULL THEN task.fencing_token ELSE task.fencing_token+1 END FROM candidate WHERE task.tenant_id=candidate.tenant_id AND task.object_id=candidate.object_id AND task.id=candidate.id RETURNING task.object_id::text AS object_id, task.id::text AS task_id, task.fencing_token"
        )
        .bind(scope.tenant_id().to_string())
        .bind(owner)
        .bind(f64::from(lease_seconds))
        .fetch_optional(transaction.connection())
        .await?;
        let Some(claimed) = claimed else {
            transaction.commit().await?;
            return Ok(None);
        };
        let object_id = parse_id::<ObjectId>(
            &claimed.try_get::<String, _>("object_id")?,
            "Task object_id",
        )?;
        let task_id = parse_id::<TaskId>(&claimed.try_get::<String, _>("task_id")?, "Task id")?;
        let fencing_token = u64::try_from(claimed.try_get::<i64, _>("fencing_token")?)
            .map_err(|_| TaskRepositoryError::InvalidPersistedValue("Task fencing token"))?;
        let task = load_task_in_transaction(
            transaction.connection(),
            scope.tenant_id(),
            object_id,
            task_id,
        )
        .await?
        .ok_or(TaskRepositoryError::InvalidPersistedValue("claimed Task"))?;
        let checkpoint_row = sqlx::query(
            "SELECT invocation_id::text, sequence, step_index, state FROM task_checkpoints WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND task_id=$3::uuid ORDER BY sequence DESC LIMIT 1"
        )
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(task_id.to_string())
        .fetch_optional(transaction.connection())
        .await?;
        let checkpoint = checkpoint_row
            .map(|row| {
                let invocation_id = parse_id::<InvocationId>(
                    &row.try_get::<String, _>("invocation_id")?,
                    "checkpoint invocation_id",
                )?;
                let sequence = u64::try_from(row.try_get::<i64, _>("sequence")?).map_err(|_| {
                    TaskRepositoryError::InvalidPersistedValue("checkpoint sequence")
                })?;
                let step_index =
                    u32::try_from(row.try_get::<i32, _>("step_index")?).map_err(|_| {
                        TaskRepositoryError::InvalidPersistedValue("checkpoint step_index")
                    })?;
                let state: Value = row.try_get("state")?;
                Ok::<_, TaskRepositoryError>(Checkpoint::new(
                    task_id,
                    invocation_id,
                    sequence,
                    step_index,
                    state,
                ))
            })
            .transpose()?;
        transaction.commit().await?;
        Ok(Some(TaskLeaseClaim::new(
            object_id,
            task,
            checkpoint,
            fencing_token,
        )))
    }

    async fn heartbeat_task(
        &self,
        scope: &Scope,
        object_id: ObjectId,
        task_id: TaskId,
        owner: &str,
        fencing_token: u64,
        lease_seconds: u32,
    ) -> Result<bool, Self::Error> {
        validate_task_lease_request(owner, lease_seconds)?;
        let mut transaction = self.context.begin_principal(scope).await?;
        let result = sqlx::query(
            "UPDATE object_tasks SET lease_until=now()+make_interval(secs => $1::double precision) WHERE tenant_id=$2::uuid AND object_id=$3::uuid AND id=$4::uuid AND lease_owner=$5 AND lease_until > now() AND fencing_token=$6 AND status='Running'"
        )
        .bind(f64::from(lease_seconds))
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(task_id.to_string())
        .bind(owner)
        .bind(to_i64(fencing_token, "Task fencing token")?)
        .execute(transaction.connection())
        .await?;
        transaction.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    async fn record_checkpoint_owned(
        &self,
        scope: &Scope,
        write: TaskCheckpointWrite<'_>,
    ) -> Result<bool, Self::Error> {
        let TaskCheckpointWrite {
            object_id,
            task_id,
            owner,
            fencing_token,
            expected_version,
            checkpoint,
        } = write;
        if checkpoint.task_id() != task_id {
            return Err(TaskRepositoryError::InvalidRequestedState(
                "checkpoint Task ID differs from the claimed Task",
            ));
        }
        let mut transaction = self.context.begin_principal(scope).await?;
        let sequence = to_i64(checkpoint.sequence(), "checkpoint sequence")?;
        let step_index = i32::try_from(checkpoint.step_index()).map_err(|_| {
            TaskRepositoryError::InvalidRequestedState(
                "checkpoint step index exceeds PostgreSQL INTEGER",
            )
        })?;
        let state = checkpoint.state().clone();
        let updated = sqlx::query(
            "UPDATE object_tasks SET version=version+1, last_checkpoint_sequence=$1, last_step_index=$2, checkpoint=$3 WHERE tenant_id=$4::uuid AND object_id=$5::uuid AND id=$6::uuid AND version=$7 AND status='Running' AND lease_owner=$8 AND lease_until > now() AND fencing_token=$9 AND last_checkpoint_sequence=$1-1 AND last_step_index IS NOT DISTINCT FROM CASE WHEN $2=0 THEN NULL ELSE $2-1 END AND EXISTS (SELECT 1 FROM task_invocations ti WHERE ti.tenant_id=$4::uuid AND ti.object_id=$5::uuid AND ti.task_id=$6::uuid AND ti.invocation_id=$10::uuid) AND EXISTS (SELECT 1 FROM object_invocations oi WHERE oi.tenant_id=$4::uuid AND oi.object_id=$5::uuid AND oi.id=$10::uuid AND oi.lease_owner=$11 AND oi.lease_until > now() AND oi.fencing_token=$12 AND oi.status NOT IN ('Completed','CompletedDegraded','Failed','Cancelled'))"
        )
        .bind(sequence)
        .bind(step_index)
        .bind(state.clone())
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(checkpoint.task_id().to_string())
        .bind(to_i64(expected_version, "expected Task version")?)
        .bind(owner)
        .bind(to_i64(fencing_token, "Task fencing token")?)
        .bind(checkpoint.invocation_id().to_string())
        .execute(transaction.connection())
        .await?;
        if updated.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(false);
        }
        sqlx::query(
            "INSERT INTO task_checkpoints (tenant_id, object_id, task_id, invocation_id, sequence, step_index, state) VALUES ($1::uuid, $2::uuid, $3::uuid, $4::uuid, $5, $6, $7)"
        )
        .bind(scope.tenant_id().to_string())
        .bind(object_id.to_string())
        .bind(checkpoint.task_id().to_string())
        .bind(checkpoint.invocation_id().to_string())
        .bind(sequence)
        .bind(step_index)
        .bind(state)
        .execute(transaction.connection())
        .await?;
        transaction.commit().await?;
        Ok(true)
    }
}

impl TaskStepStore for TaskRepository {
    type Error = TaskRepositoryError;

    async fn begin_step(
        &self,
        scope: &Scope,
        request: TaskStepStartRequest,
    ) -> Result<TaskStepStart, Self::Error> {
        let lease = &request.lease;
        let identity = &request.identity;
        if identity.task_id() != lease.task_id {
            return Err(TaskRepositoryError::StepIdentityMismatch);
        }
        if lease.owner.trim().is_empty() || lease.owner.len() > 128 {
            return Err(TaskRepositoryError::InvalidRequestedState(
                "invalid Task step lease owner",
            ));
        }

        let mut transaction = self.context.begin_principal(scope).await?;
        let task = sqlx::query(
            "SELECT last_step_index FROM object_tasks WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid AND status='Running' AND version=$4 AND lease_owner=$5 AND lease_until > now() AND fencing_token=$6 AND EXISTS (SELECT 1 FROM task_invocations ti WHERE ti.tenant_id=$1::uuid AND ti.object_id=$2::uuid AND ti.task_id=$3::uuid AND ti.invocation_id=$7::uuid) AND EXISTS (SELECT 1 FROM object_invocations oi WHERE oi.tenant_id=$1::uuid AND oi.object_id=$2::uuid AND oi.id=$7::uuid AND oi.lease_owner=$8 AND oi.lease_until > now() AND oi.fencing_token=$9 AND oi.status NOT IN ('Completed','CompletedDegraded','Failed','Cancelled')) FOR UPDATE",
        )
        .bind(scope.tenant_id().to_string())
        .bind(lease.object_id.to_string())
        .bind(lease.task_id.to_string())
        .bind(to_i64(lease.expected_version, "expected Task version")?)
        .bind(&lease.owner)
        .bind(to_i64(lease.fencing_token, "Task fencing token")?)
        .bind(lease.invocation_id.to_string())
        .bind(&lease.invocation_owner)
        .bind(to_i64(lease.invocation_fencing_token.value(), "Invocation fencing token")?)
        .fetch_optional(transaction.connection())
        .await?
        .ok_or(TaskRepositoryError::StepIdentityMismatch)?;

        let last_step = task
            .try_get::<Option<i32>, _>("last_step_index")?
            .map(u32::try_from)
            .transpose()
            .map_err(|_| TaskRepositoryError::InvalidPersistedValue("Task step cursor"))?;
        let next_step = last_step
            .map_or(Some(0), |step| step.checked_add(1))
            .ok_or(TaskRepositoryError::InvalidPersistedValue(
                "Task step cursor",
            ))?;
        if identity.step_index() > next_step {
            return Err(TaskRepositoryError::StepIdentityMismatch);
        }

        if identity.step_index() == next_step {
            sqlx::query(
                "INSERT INTO task_step_executions (tenant_id,object_id,task_id,step_index,idempotency_key,input_hash,status) VALUES ($1::uuid,$2::uuid,$3::uuid,$4,$5,$6,'Started') ON CONFLICT (tenant_id,object_id,task_id,step_index) DO NOTHING",
            )
            .bind(scope.tenant_id().to_string())
            .bind(lease.object_id.to_string())
            .bind(lease.task_id.to_string())
            .bind(i32::try_from(identity.step_index()).map_err(|_| TaskRepositoryError::InvalidRequestedState("Task step index exceeds PostgreSQL INTEGER"))?)
            .bind(identity.idempotency_key())
            .bind(request.input_hash.to_vec())
            .execute(transaction.connection())
            .await?;
        }

        let row = sqlx::query(
            "SELECT idempotency_key,input_hash,status,result FROM task_step_executions WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND task_id=$3::uuid AND step_index=$4",
        )
        .bind(scope.tenant_id().to_string())
        .bind(lease.object_id.to_string())
        .bind(lease.task_id.to_string())
        .bind(i32::try_from(identity.step_index()).map_err(|_| TaskRepositoryError::InvalidRequestedState("Task step index exceeds PostgreSQL INTEGER"))?)
        .fetch_optional(transaction.connection())
        .await?
        .ok_or(TaskRepositoryError::StepIdentityMismatch)?;

        let stored_key: String = row.try_get("idempotency_key")?;
        let stored_hash: Vec<u8> = row.try_get("input_hash")?;
        if stored_key != identity.idempotency_key()
            || stored_hash.as_slice() != request.input_hash.as_slice()
        {
            return Err(TaskRepositoryError::StepInputMismatch);
        }

        let status: String = row.try_get("status")?;
        let outcome = if status == "Completed" {
            let checkpoint_row = sqlx::query(
                "SELECT invocation_id::text,sequence,step_index,state FROM task_checkpoints WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND task_id=$3::uuid AND step_index=$4",
            )
            .bind(scope.tenant_id().to_string())
            .bind(lease.object_id.to_string())
            .bind(lease.task_id.to_string())
            .bind(i32::try_from(identity.step_index()).map_err(|_| TaskRepositoryError::InvalidRequestedState("Task step index exceeds PostgreSQL INTEGER"))?)
            .fetch_one(transaction.connection())
            .await?;
            let invocation_id = parse_id::<InvocationId>(
                &checkpoint_row.try_get::<String, _>("invocation_id")?,
                "checkpoint invocation_id",
            )?;
            let sequence = u64::try_from(checkpoint_row.try_get::<i64, _>("sequence")?)
                .map_err(|_| TaskRepositoryError::InvalidPersistedValue("checkpoint sequence"))?;
            let step_index = u32::try_from(checkpoint_row.try_get::<i32, _>("step_index")?)
                .map_err(|_| TaskRepositoryError::InvalidPersistedValue("checkpoint step index"))?;
            let state: Value = checkpoint_row.try_get("state")?;
            let result: Value = row.try_get("result")?;
            TaskStepStart::AlreadyCompleted {
                checkpoint: Checkpoint::new(
                    lease.task_id,
                    invocation_id,
                    sequence,
                    step_index,
                    state,
                ),
                result,
            }
        } else if status == "Started" && identity.step_index() == next_step {
            TaskStepStart::Execute {
                idempotency_key: stored_key,
            }
        } else {
            return Err(TaskRepositoryError::StepIdentityMismatch);
        };

        transaction.commit().await?;
        Ok(outcome)
    }

    async fn complete_step(
        &self,
        scope: &Scope,
        completion: TaskStepCompletion,
    ) -> Result<bool, Self::Error> {
        let lease = &completion.lease;
        let identity = &completion.identity;
        if identity.task_id() != lease.task_id
            || completion.checkpoint.task_id() != lease.task_id
            || completion.checkpoint.step_index() != identity.step_index()
            || completion.checkpoint.sequence() != u64::from(identity.step_index()) + 1
            || completion.checkpoint.invocation_id() != lease.invocation_id
        {
            return Err(TaskRepositoryError::StepIdentityMismatch);
        }
        if lease.owner.trim().is_empty() || lease.owner.len() > 128 {
            return Err(TaskRepositoryError::InvalidRequestedState(
                "invalid Task step lease owner",
            ));
        }

        let sequence = to_i64(completion.checkpoint.sequence(), "checkpoint sequence")?;
        let step_index = i32::try_from(identity.step_index()).map_err(|_| {
            TaskRepositoryError::InvalidRequestedState("Task step index exceeds PostgreSQL INTEGER")
        })?;
        let state = completion.checkpoint.state().clone();
        let mut transaction = self.context.begin_principal(scope).await?;

        let advanced = sqlx::query(
            "UPDATE object_tasks SET version=version+1,last_checkpoint_sequence=$1,last_step_index=$2,checkpoint=$3 WHERE tenant_id=$4::uuid AND object_id=$5::uuid AND id=$6::uuid AND version=$7 AND status='Running' AND lease_owner=$8 AND lease_until > now() AND fencing_token=$9 AND last_checkpoint_sequence=$1-1 AND last_step_index IS NOT DISTINCT FROM CASE WHEN $2=0 THEN NULL ELSE $2-1 END AND EXISTS (SELECT 1 FROM task_invocations ti WHERE ti.tenant_id=$4::uuid AND ti.object_id=$5::uuid AND ti.task_id=$6::uuid AND ti.invocation_id=$10::uuid) AND EXISTS (SELECT 1 FROM object_invocations oi WHERE oi.tenant_id=$4::uuid AND oi.object_id=$5::uuid AND oi.id=$10::uuid AND oi.lease_owner=$11 AND oi.lease_until > now() AND oi.fencing_token=$12 AND oi.status NOT IN ('Completed','CompletedDegraded','Failed','Cancelled'))",
        )
        .bind(sequence)
        .bind(step_index)
        .bind(state.clone())
        .bind(scope.tenant_id().to_string())
        .bind(lease.object_id.to_string())
        .bind(lease.task_id.to_string())
        .bind(to_i64(lease.expected_version, "expected Task version")?)
        .bind(&lease.owner)
        .bind(to_i64(lease.fencing_token, "Task fencing token")?)
        .bind(lease.invocation_id.to_string())
        .bind(&lease.invocation_owner)
        .bind(to_i64(lease.invocation_fencing_token.value(), "Invocation fencing token")?)
        .execute(transaction.connection())
        .await?;
        if advanced.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(false);
        }

        sqlx::query(
            "INSERT INTO task_checkpoints (tenant_id,object_id,task_id,invocation_id,sequence,step_index,state) VALUES ($1::uuid,$2::uuid,$3::uuid,$4::uuid,$5,$6,$7)",
        )
        .bind(scope.tenant_id().to_string())
        .bind(lease.object_id.to_string())
        .bind(lease.task_id.to_string())
        .bind(lease.invocation_id.to_string())
        .bind(sequence)
        .bind(step_index)
        .bind(state)
        .execute(transaction.connection())
        .await?;

        let completed = sqlx::query(
            "UPDATE task_step_executions SET status='Completed',result=$1,completed_step_index=$2,completed_at=now() WHERE tenant_id=$3::uuid AND object_id=$4::uuid AND task_id=$5::uuid AND step_index=$2 AND idempotency_key=$6 AND input_hash=$7 AND status='Started'",
        )
        .bind(completion.result)
        .bind(step_index)
        .bind(scope.tenant_id().to_string())
        .bind(lease.object_id.to_string())
        .bind(lease.task_id.to_string())
        .bind(identity.idempotency_key())
        .bind(completion.input_hash.to_vec())
        .execute(transaction.connection())
        .await?;
        if completed.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(false);
        }

        transaction.commit().await?;
        Ok(true)
    }
}

fn validate_task_lease_request(owner: &str, lease_seconds: u32) -> Result<(), TaskRepositoryError> {
    if owner.trim().is_empty() || owner.len() > 128 || !(3..=3600).contains(&lease_seconds) {
        return Err(TaskRepositoryError::InvalidRequestedState(
            "invalid Task lease owner or duration",
        ));
    }
    Ok(())
}

async fn load_task_in_transaction(
    connection: &mut PgConnection,
    tenant_id: TenantId,
    object_id: ObjectId,
    task_id: TaskId,
) -> Result<Option<Task>, TaskRepositoryError> {
    let row = sqlx::query(
        "SELECT status, version, last_checkpoint_sequence, last_step_index FROM object_tasks WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND id=$3::uuid FOR SHARE",
    )
    .bind(tenant_id.to_string())
    .bind(object_id.to_string())
    .bind(task_id.to_string())
    .fetch_optional(&mut *connection)
    .await?;

    let Some(row) = row else {
        return Ok(None);
    };
    let status = parse_task_status(&row.try_get::<String, _>("status")?)?;
    let version = u64::try_from(row.try_get::<i64, _>("version")?)
        .map_err(|_| TaskRepositoryError::InvalidPersistedValue("Task version"))?;
    let sequence = u64::try_from(row.try_get::<i64, _>("last_checkpoint_sequence")?)
        .map_err(|_| TaskRepositoryError::InvalidPersistedValue("checkpoint sequence"))?;
    let step = row
        .try_get::<Option<i32>, _>("last_step_index")?
        .map(u32::try_from)
        .transpose()
        .map_err(|_| TaskRepositoryError::InvalidPersistedValue("checkpoint step index"))?;

    let invocation_rows = sqlx::query(
        "SELECT invocation_id::text FROM task_invocations WHERE tenant_id=$1::uuid AND object_id=$2::uuid AND task_id=$3::uuid ORDER BY attached_at, invocation_id",
    )
    .bind(tenant_id.to_string())
    .bind(object_id.to_string())
    .bind(task_id.to_string())
    .fetch_all(&mut *connection)
    .await?;
    let mut invocation_ids = Vec::with_capacity(invocation_rows.len());
    for row in invocation_rows {
        invocation_ids.push(parse_id::<InvocationId>(
            &row.try_get::<String, _>("invocation_id")?,
            "Invocation ID",
        )?);
    }

    Task::from_persisted(
        task_id,
        tenant_id,
        status,
        version,
        invocation_ids,
        sequence,
        step,
    )
    .map(Some)
    .map_err(TaskRepositoryError::Domain)
}

fn validate_scope(scope: &Scope, tenant_id: TenantId) -> Result<(), TaskRepositoryError> {
    if scope.tenant_id() != tenant_id {
        return Err(TaskRepositoryError::TenantMismatch);
    }
    Ok(())
}

fn task_status_name(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Pending => "Pending",
        TaskStatus::Running => "Running",
        TaskStatus::Waiting => "Waiting",
        TaskStatus::Completed => "Completed",
        TaskStatus::Failed => "Failed",
        TaskStatus::Cancelled => "Cancelled",
    }
}

fn parse_task_status(value: &str) -> Result<TaskStatus, TaskRepositoryError> {
    match value {
        "Pending" => Ok(TaskStatus::Pending),
        "Running" => Ok(TaskStatus::Running),
        "Waiting" => Ok(TaskStatus::Waiting),
        "Completed" => Ok(TaskStatus::Completed),
        "Failed" => Ok(TaskStatus::Failed),
        "Cancelled" => Ok(TaskStatus::Cancelled),
        _ => Err(TaskRepositoryError::InvalidPersistedValue("Task status")),
    }
}

fn parse_id<T: FromStr<Err = uuid::Error>>(
    value: &str,
    field: &'static str,
) -> Result<T, TaskRepositoryError> {
    value
        .parse()
        .map_err(|_| TaskRepositoryError::InvalidPersistedValue(field))
}

fn to_i64(value: u64, field: &'static str) -> Result<i64, TaskRepositoryError> {
    i64::try_from(value).map_err(|_| TaskRepositoryError::InvalidRequestedState(field))
}

fn map_duplicate_invocation(error: sqlx::Error) -> TaskRepositoryError {
    match &error {
        sqlx::Error::Database(database) if database.code().as_deref() == Some("23505") => {
            TaskRepositoryError::DuplicateInvocation
        }
        _ => TaskRepositoryError::Database(error),
    }
}

#[derive(Debug)]
pub enum TaskRepositoryError {
    Context(ContextTransactionError),
    Database(sqlx::Error),
    Domain(TaskError),
    TenantMismatch,
    DuplicateInvocation,
    InvalidPersistedValue(&'static str),
    InvalidRequestedState(&'static str),
    StepInputMismatch,
    StepIdentityMismatch,
}

impl fmt::Display for TaskRepositoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Context(error) => {
                write!(formatter, "Task context initialization failed: {error}")
            }
            Self::Database(error) => write!(formatter, "Task persistence failed: {error}"),
            Self::Domain(error) => write!(
                formatter,
                "persisted Task violates domain invariants: {error:?}"
            ),
            Self::TenantMismatch => formatter.write_str("Task tenant does not match trusted Scope"),
            Self::DuplicateInvocation => {
                formatter.write_str("Invocation is already attached to this Task")
            }
            Self::InvalidPersistedValue(field) => {
                write!(formatter, "persisted Task has invalid {field}")
            }
            Self::StepInputMismatch => {
                formatter.write_str("Task step retry input differs from the original request")
            }
            Self::StepIdentityMismatch => {
                formatter.write_str("Task step identity does not match the durable Task cursor")
            }
            Self::InvalidRequestedState(reason) => {
                write!(formatter, "invalid Task write request: {reason}")
            }
        }
    }
}

impl std::error::Error for TaskRepositoryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Context(error) => Some(error),
            Self::Database(error) => Some(error),
            Self::Domain(_) => None,
            _ => None,
        }
    }
}

impl From<ContextTransactionError> for TaskRepositoryError {
    fn from(error: ContextTransactionError) -> Self {
        Self::Context(error)
    }
}

impl From<sqlx::Error> for TaskRepositoryError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

impl From<TaskError> for TaskRepositoryError {
    fn from(error: TaskError) -> Self {
        Self::Domain(error)
    }
}
