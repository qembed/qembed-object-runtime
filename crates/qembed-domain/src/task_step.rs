//! Durable identity and persistence port for idempotent Task step execution.
//!
//! A Started marker is persisted before invoking a step handler. A retry uses
//! the same Task/step idempotency key and input hash. Handlers must honor that
//! key; the ledger prevents re-running a Completed step but cannot make an
//! arbitrary external side effect exactly-once.

use std::error::Error;
use std::future::Future;

use serde_json::Value;

use crate::{
    ids::{InvocationId, ObjectId, TaskId},
    invocation::FencingToken,
    scope::Scope,
    task::Checkpoint,
    task_lease::TaskLeaseClaim,
};

/// Stable identity for one Task-wide step, independent of Invocation attempts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskStepIdentity {
    task_id: TaskId,
    step_index: u32,
    idempotency_key: String,
}

impl TaskStepIdentity {
    #[must_use]
    pub fn new(task_id: TaskId, step_index: u32) -> Self {
        Self {
            task_id,
            step_index,
            idempotency_key: format!("qembed:task:{task_id}:step:{step_index}"),
        }
    }

    #[must_use]
    pub const fn task_id(&self) -> TaskId {
        self.task_id
    }

    #[must_use]
    pub const fn step_index(&self) -> u32 {
        self.step_index
    }

    #[must_use]
    pub fn idempotency_key(&self) -> &str {
        &self.idempotency_key
    }
}

/// Invocation lease authority accompanying the parent Task claim.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvocationLeaseProof {
    invocation_id: InvocationId,
    owner: String,
    fencing_token: FencingToken,
}

impl InvocationLeaseProof {
    #[must_use]
    pub fn new(
        invocation_id: InvocationId,
        owner: impl Into<String>,
        fencing_token: FencingToken,
    ) -> Self {
        Self {
            invocation_id,
            owner: owner.into(),
            fencing_token,
        }
    }

    #[must_use]
    pub const fn invocation_id(&self) -> InvocationId {
        self.invocation_id
    }

    #[must_use]
    pub fn owner(&self) -> &str {
        &self.owner
    }

    #[must_use]
    pub const fn fencing_token(&self) -> FencingToken {
        self.fencing_token
    }
}

/// Exact Task lease authority required for a step ledger mutation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskStepLease {
    pub object_id: ObjectId,
    pub task_id: TaskId,
    pub invocation_id: InvocationId,
    pub invocation_owner: String,
    pub invocation_fencing_token: FencingToken,
    pub owner: String,
    pub fencing_token: u64,
    pub expected_version: u64,
}

impl TaskStepLease {
    #[must_use]
    pub fn new(
        task_claim: &TaskLeaseClaim,
        task_owner: impl Into<String>,
        invocation_id: InvocationId,
        invocation_owner: impl Into<String>,
        invocation_fencing_token: FencingToken,
    ) -> Self {
        Self {
            object_id: task_claim.object_id(),
            task_id: task_claim.task().id(),
            invocation_id,
            invocation_owner: invocation_owner.into(),
            invocation_fencing_token,
            owner: task_owner.into(),
            fencing_token: task_claim.fencing_token(),
            expected_version: task_claim.task().version(),
        }
    }
}

/// Inputs used to durably start or recover a step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskStepStartRequest {
    pub lease: TaskStepLease,
    pub identity: TaskStepIdentity,
    pub input_hash: [u8; 32],
}

/// Result of checking the durable step ledger.
#[derive(Clone, Debug, PartialEq)]
pub enum TaskStepStart {
    /// Execute/re-execute with this stable key. The handler must honor the key.
    Execute { idempotency_key: String },
    /// The step already committed. Resume must consume this result, not execute.
    AlreadyCompleted {
        checkpoint: Checkpoint,
        result: Value,
    },
}

/// Atomic completion of a step, Task cursor, and immutable checkpoint.
#[derive(Clone, Debug, PartialEq)]
pub struct TaskStepCompletion {
    pub lease: TaskStepLease,
    pub identity: TaskStepIdentity,
    pub input_hash: [u8; 32],
    pub checkpoint: Checkpoint,
    pub result: Value,
}

/// PostgreSQL-backed durable idempotency boundary for Task steps.
pub trait TaskStepStore: Send + Sync {
    type Error: Error + Send + Sync + 'static;

    fn begin_step(
        &self,
        scope: &Scope,
        request: TaskStepStartRequest,
    ) -> impl Future<Output = Result<TaskStepStart, Self::Error>> + Send;

    fn complete_step(
        &self,
        scope: &Scope,
        completion: TaskStepCompletion,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_idempotency_key_is_stable_across_invocation_attempts() {
        let task_id = TaskId::new();
        let first = TaskStepIdentity::new(task_id, 7);
        let retry = TaskStepIdentity::new(task_id, 7);
        let next = TaskStepIdentity::new(task_id, 8);
        assert_eq!(first, retry);
        assert_ne!(first.idempotency_key(), next.idempotency_key());
        assert!(first.idempotency_key().contains(&task_id.to_string()));
    }
}
