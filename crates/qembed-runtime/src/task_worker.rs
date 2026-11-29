//! Task scheduler/worker boundary built on the durable Task lease.

use std::{error::Error, fmt};

use qembed_domain::{
    ids::{ObjectId, TaskId},
    scope::Scope,
    task::{Checkpoint, TaskError},
    task_lease::{TaskCheckpointWrite, TaskLeaseClaim, TaskLeaseStore},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskWorkerConfig {
    worker_id: String,
    lease_seconds: u32,
}

impl TaskWorkerConfig {
    pub fn new(
        worker_id: impl Into<String>,
        lease_seconds: u32,
    ) -> Result<Self, TaskWorkerConfigError> {
        let worker_id = worker_id.into();
        if worker_id.trim().is_empty()
            || worker_id.len() > 128
            || !(3..=3600).contains(&lease_seconds)
        {
            return Err(TaskWorkerConfigError);
        }
        Ok(Self {
            worker_id,
            lease_seconds,
        })
    }

    #[must_use]
    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TaskWorkerConfigError;

impl fmt::Display for TaskWorkerConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Task worker identity or lease duration is invalid")
    }
}
impl Error for TaskWorkerConfigError {}

#[derive(Debug)]
pub enum TaskWorkerError<E> {
    Store(E),
    LeaseLost,
    Domain(TaskError),
}

impl<E: fmt::Display> fmt::Display for TaskWorkerError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => write!(f, "Task worker store failed: {error}"),
            Self::LeaseLost => f.write_str("Task lease is no longer owned by this worker"),
            Self::Domain(error) => {
                write!(f, "Task checkpoint violates domain contract: {error:?}")
            }
        }
    }
}
impl<E: Error + 'static> Error for TaskWorkerError<E> {}

/// A claimed Task and the exact resume cursor the worker must continue from.
#[derive(Clone, Debug, PartialEq)]
pub struct ScheduledTask {
    claim: TaskLeaseClaim,
}

impl ScheduledTask {
    #[must_use]
    pub const fn object_id(&self) -> ObjectId {
        self.claim.object_id()
    }

    #[must_use]
    pub const fn task(&self) -> &qembed_domain::task::Task {
        self.claim.task()
    }

    #[must_use]
    pub const fn checkpoint(&self) -> Option<&Checkpoint> {
        self.claim.checkpoint()
    }

    #[must_use]
    pub const fn next_step_index(&self) -> Option<u32> {
        self.claim.next_step_index()
    }

    #[must_use]
    pub const fn fencing_token(&self) -> u64 {
        self.claim.fencing_token()
    }
}

/// Claims and renews durable Task work. Execution of each child Invocation
/// remains delegated to the existing InvocationWorker and its independent lease.
pub struct TaskWorker<S> {
    store: S,
    config: TaskWorkerConfig,
}

impl<S: TaskLeaseStore> TaskWorker<S> {
    #[must_use]
    pub const fn new(store: S, config: TaskWorkerConfig) -> Self {
        Self { store, config }
    }

    pub async fn claim(
        &self,
        scope: &Scope,
        object_id: ObjectId,
        task_id: TaskId,
    ) -> Result<Option<ScheduledTask>, TaskWorkerError<S::Error>> {
        self.store
            .claim_task(
                scope,
                object_id,
                task_id,
                &self.config.worker_id,
                self.config.lease_seconds,
            )
            .await
            .map(|claim| claim.map(|claim| ScheduledTask { claim }))
            .map_err(TaskWorkerError::Store)
    }

    /// Claims the next eligible Task for this tenant. PostgreSQL orders eligible
    /// Tasks and uses SKIP LOCKED so concurrent schedulers take different rows.
    pub async fn claim_next(
        &self,
        scope: &Scope,
    ) -> Result<Option<ScheduledTask>, TaskWorkerError<S::Error>> {
        self.store
            .claim_next_task(scope, &self.config.worker_id, self.config.lease_seconds)
            .await
            .map(|claim| claim.map(|claim| ScheduledTask { claim }))
            .map_err(TaskWorkerError::Store)
    }

    pub async fn heartbeat(
        &self,
        scope: &Scope,
        scheduled: &ScheduledTask,
    ) -> Result<(), TaskWorkerError<S::Error>> {
        let live = self
            .store
            .heartbeat_task(
                scope,
                scheduled.object_id(),
                scheduled.task().id(),
                &self.config.worker_id,
                scheduled.fencing_token(),
                self.config.lease_seconds,
            )
            .await
            .map_err(TaskWorkerError::Store)?;
        if live {
            Ok(())
        } else {
            Err(TaskWorkerError::LeaseLost)
        }
    }

    pub async fn record_checkpoint(
        &self,
        scope: &Scope,
        scheduled: &mut ScheduledTask,
        checkpoint: &Checkpoint,
    ) -> Result<bool, TaskWorkerError<S::Error>> {
        let mut task = scheduled.task().clone();
        task.record_checkpoint(checkpoint)
            .map_err(TaskWorkerError::Domain)?;
        let recorded = self
            .store
            .record_checkpoint_owned(
                scope,
                TaskCheckpointWrite::new(
                    scheduled.object_id(),
                    scheduled.task().id(),
                    &self.config.worker_id,
                    scheduled.fencing_token(),
                    scheduled.task().version(),
                    checkpoint,
                ),
            )
            .await
            .map_err(TaskWorkerError::Store)?;
        if recorded {
            scheduled.claim = TaskLeaseClaim::new(
                scheduled.object_id(),
                task,
                Some(checkpoint.clone()),
                scheduled.fencing_token(),
            );
        }
        Ok(recorded)
    }
}
