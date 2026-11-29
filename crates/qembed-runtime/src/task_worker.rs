//! Task scheduler/worker boundary built on the durable Task lease.

use std::{error::Error, fmt, future::Future};

use qembed_domain::{
    ids::{ObjectId, TaskId},
    scope::Scope,
    task::{Checkpoint, TaskError},
    task_lease::{TaskCheckpointWrite, TaskLeaseClaim, TaskLeaseStore},
    task_step::{
        InvocationLeaseProof, TaskStepCompletion, TaskStepIdentity, TaskStepLease, TaskStepStart,
        TaskStepStartRequest, TaskStepStore,
    },
};
use serde_json::Value;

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

/// Result of one idempotent Task step.
#[derive(Clone, Debug, PartialEq)]
pub enum TaskStepOutcome {
    Executed {
        checkpoint: Checkpoint,
        result: Value,
    },
    AlreadyCompleted {
        checkpoint: Checkpoint,
        result: Value,
    },
}

/// Errors from step orchestration, preserving handler and persistence failures.
#[derive(Debug)]
pub enum TaskStepWorkerError<StoreError, HandlerError> {
    Store(StoreError),
    Handler(HandlerError),
    LeaseLost,
    Domain(TaskError),
    CursorExhausted,
}

impl<S: fmt::Display, H: fmt::Display> fmt::Display for TaskStepWorkerError<S, H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => write!(f, "Task step persistence failed: {error}"),
            Self::Handler(error) => write!(f, "Task step handler failed: {error}"),
            Self::LeaseLost => f.write_str("Task lease was lost before step completion"),
            Self::Domain(error) => write!(f, "Task step violates domain contract: {error:?}"),
            Self::CursorExhausted => f.write_str("Task step cursor is exhausted"),
        }
    }
}

impl<S, H> Error for TaskStepWorkerError<S, H>
where
    S: Error + 'static,
    H: Error + 'static,
{
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Store(error) => Some(error),
            Self::Handler(error) => Some(error),
            Self::Domain(_) | Self::LeaseLost | Self::CursorExhausted => None,
        }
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

    /// Runs the next Task step with a stable Task/step idempotency key.
    ///
    /// Both Task and Invocation leases are checked before step execution and again at completion.
    /// The handler is called outside database transactions. If the process
    /// crashes after the handler's side effect but before checkpoint commit,
    /// the next worker receives the same key and input hash. The handler MUST
    /// honor that key at its side-effect boundary; otherwise the operation is
    /// not safe to replay. Once the checkpoint commits, future resumes advance
    /// past this step and never invoke its handler again.
    pub async fn execute_step<Handler, HandlerFuture, HandlerError>(
        &self,
        scope: &Scope,
        scheduled: &mut ScheduledTask,
        invocation_lease: InvocationLeaseProof,
        input_hash: [u8; 32],
        handler: Handler,
    ) -> Result<TaskStepOutcome, TaskStepWorkerError<<S as TaskLeaseStore>::Error, HandlerError>>
    where
        S: TaskStepStore<Error = <S as TaskLeaseStore>::Error>,
        Handler: FnOnce(&str) -> HandlerFuture,
        HandlerFuture: Future<Output = Result<Value, HandlerError>>,
        HandlerError: Error + Send + Sync + 'static,
    {
        let step_index = scheduled
            .next_step_index()
            .ok_or(TaskStepWorkerError::CursorExhausted)?;
        let identity = TaskStepIdentity::new(scheduled.task().id(), step_index);
        let lease = TaskStepLease::new(
            &scheduled.claim,
            self.config.worker_id.clone(),
            invocation_lease.invocation_id(),
            invocation_lease.owner(),
            invocation_lease.fencing_token(),
        );
        let start = self
            .store
            .begin_step(
                scope,
                TaskStepStartRequest {
                    lease: lease.clone(),
                    identity: identity.clone(),
                    input_hash,
                },
            )
            .await
            .map_err(TaskStepWorkerError::Store)?;

        match start {
            TaskStepStart::AlreadyCompleted { checkpoint, result } => {
                Ok(TaskStepOutcome::AlreadyCompleted { checkpoint, result })
            }
            TaskStepStart::Execute { idempotency_key } => {
                let result = handler(&idempotency_key)
                    .await
                    .map_err(TaskStepWorkerError::Handler)?;
                let checkpoint = Checkpoint::new(
                    scheduled.task().id(),
                    invocation_lease.invocation_id(),
                    u64::from(step_index) + 1,
                    step_index,
                    result.clone(),
                );
                let mut next_task = scheduled.task().clone();
                next_task
                    .record_checkpoint(&checkpoint)
                    .map_err(TaskStepWorkerError::Domain)?;
                let committed = self
                    .store
                    .complete_step(
                        scope,
                        TaskStepCompletion {
                            lease,
                            identity,
                            input_hash,
                            checkpoint: checkpoint.clone(),
                            result: result.clone(),
                        },
                    )
                    .await
                    .map_err(TaskStepWorkerError::Store)?;
                if !committed {
                    return Err(TaskStepWorkerError::LeaseLost);
                }
                scheduled.claim = TaskLeaseClaim::new(
                    scheduled.object_id(),
                    next_task,
                    Some(checkpoint.clone()),
                    scheduled.fencing_token(),
                );
                Ok(TaskStepOutcome::Executed { checkpoint, result })
            }
        }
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


#[cfg(test)]
mod tests {
    use super::*;
    use qembed_domain::{
        ids::{InvocationId, TenantId},
        invocation::FencingToken,
        task::Task,
        task_lease::{TaskCheckpointWrite, TaskLeaseClaim, TaskLeaseStore},
        task_step::{
            InvocationLeaseProof, TaskStepCompletion, TaskStepStart, TaskStepStartRequest,
            TaskStepStore,
        },
        test_support::scope_for_tenant,
    };
    use std::{future::Future, io};

    struct AlreadyCompletedStore {
        claim: TaskLeaseClaim,
        checkpoint: Checkpoint,
        result: Value,
    }

    impl TaskLeaseStore for AlreadyCompletedStore {
        type Error = io::Error;

        fn claim_task(
            &self,
            _scope: &Scope,
            _object_id: ObjectId,
            _task_id: TaskId,
            _owner: &str,
            _lease_seconds: u32,
        ) -> impl Future<Output = Result<Option<TaskLeaseClaim>, Self::Error>> + Send {
            let claim = self.claim.clone();
            async move { Ok(Some(claim)) }
        }

        fn claim_next_task(
            &self,
            _scope: &Scope,
            _owner: &str,
            _lease_seconds: u32,
        ) -> impl Future<Output = Result<Option<TaskLeaseClaim>, Self::Error>> + Send {
            async { Ok(None) }
        }

        fn heartbeat_task(
            &self,
            _scope: &Scope,
            _object_id: ObjectId,
            _task_id: TaskId,
            _owner: &str,
            _fencing_token: u64,
            _lease_seconds: u32,
        ) -> impl Future<Output = Result<bool, Self::Error>> + Send {
            async { Ok(true) }
        }

        fn record_checkpoint_owned(
            &self,
            _scope: &Scope,
            _write: TaskCheckpointWrite<'_>,
        ) -> impl Future<Output = Result<bool, Self::Error>> + Send {
            async { Ok(true) }
        }
    }

    impl TaskStepStore for AlreadyCompletedStore {
        type Error = io::Error;

        fn begin_step(
            &self,
            _scope: &Scope,
            _request: TaskStepStartRequest,
        ) -> impl Future<Output = Result<TaskStepStart, Self::Error>> + Send {
            let checkpoint = self.checkpoint.clone();
            let result = self.result.clone();
            async move {
                Ok(TaskStepStart::AlreadyCompleted {
                    checkpoint,
                    result,
                })
            }
        }

        fn complete_step(
            &self,
            _scope: &Scope,
            _completion: TaskStepCompletion,
        ) -> impl Future<Output = Result<bool, Self::Error>> + Send {
            async { Ok(true) }
        }
    }

    #[tokio::test]
    async fn already_completed_step_never_invokes_the_handler() {
        let tenant_id = TenantId::new();
        let object_id = ObjectId::new();
        let task_id = TaskId::new();
        let invocation_id = InvocationId::new();
        let checkpoint = Checkpoint::new(
            task_id,
            invocation_id,
            1,
            0,
            serde_json::json!({"checkpoint": "persisted"}),
        );
        let result = serde_json::json!({"result": "persisted"});
        let store = AlreadyCompletedStore {
            claim: TaskLeaseClaim::new(
                object_id,
                Task::new(task_id, tenant_id),
                None,
                7,
            ),
            checkpoint: checkpoint.clone(),
            result: result.clone(),
        };
        let worker = TaskWorker::new(
            store,
            TaskWorkerConfig::new("already-completed-worker", 30).unwrap(),
        );
        let scope = scope_for_tenant(tenant_id);
        let mut scheduled = worker
            .claim(&scope, object_id, task_id)
            .await
            .unwrap()
            .unwrap();
        let invocation_lease =
            InvocationLeaseProof::new(invocation_id, "invocation-worker", FencingToken::from_value(3));
        let mut handler_called = false;

        let outcome = worker
            .execute_step(
                &scope,
                &mut scheduled,
                invocation_lease,
                [0x71_u8; 32],
                |_key| {
                    handler_called = true;
                    async {
                        Ok::<Value, io::Error>(serde_json::json!({"unexpected": true}))
                    }
                },
            )
            .await
            .unwrap();

        assert!(!handler_called);
        assert_eq!(
            outcome,
            TaskStepOutcome::AlreadyCompleted { checkpoint, result }
        );
        assert_eq!(scheduled.next_step_index(), Some(0));
    }
}
