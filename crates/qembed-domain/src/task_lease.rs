//! Lease and scheduling contract for long-lived Task execution.

use std::error::Error;
use std::future::Future;

use crate::{
    ids::{ObjectId, TaskId},
    scope::Scope,
    task::{Checkpoint, Task},
};

/// A Task claimed by one worker, including the latest durable resume point.
#[derive(Clone, Debug, PartialEq)]
pub struct TaskLeaseClaim {
    object_id: ObjectId,
    task: Task,
    checkpoint: Option<Checkpoint>,
    fencing_token: u64,
}

impl TaskLeaseClaim {
    #[must_use]
    pub const fn new(
        object_id: ObjectId,
        task: Task,
        checkpoint: Option<Checkpoint>,
        fencing_token: u64,
    ) -> Self {
        Self {
            object_id,
            task,
            checkpoint,
            fencing_token,
        }
    }

    #[must_use]
    pub const fn object_id(&self) -> ObjectId {
        self.object_id
    }

    #[must_use]
    pub const fn task(&self) -> &Task {
        &self.task
    }

    #[must_use]
    pub const fn checkpoint(&self) -> Option<&Checkpoint> {
        self.checkpoint.as_ref()
    }

    #[must_use]
    pub const fn fencing_token(&self) -> u64 {
        self.fencing_token
    }

    /// First step not yet represented by a committed checkpoint.
    #[must_use]
    pub const fn next_step_index(&self) -> Option<u32> {
        match self.task.last_step_index() {
            Some(step) => step.checked_add(1),
            None => Some(0),
        }
    }
}

/// Server-side inputs for one lease-fenced checkpoint commit.
#[derive(Clone, Copy, Debug)]
pub struct TaskCheckpointWrite<'a> {
    pub object_id: ObjectId,
    pub task_id: TaskId,
    pub owner: &'a str,
    pub fencing_token: u64,
    pub expected_version: u64,
    pub checkpoint: &'a Checkpoint,
}

impl<'a> TaskCheckpointWrite<'a> {
    #[must_use]
    pub const fn new(
        object_id: ObjectId,
        task_id: TaskId,
        owner: &'a str,
        fencing_token: u64,
        expected_version: u64,
        checkpoint: &'a Checkpoint,
    ) -> Self {
        Self {
            object_id,
            task_id,
            owner,
            fencing_token,
            expected_version,
            checkpoint,
        }
    }
}

/// Persistence boundary for Task scheduling and exclusive worker ownership.
///
/// Implementations must atomically claim only Pending/Waiting Tasks or Tasks
/// whose previous lease expired. Reclaiming an expired lease advances the
/// fencing token. Heartbeats cannot revive an expired lease.
pub trait TaskLeaseStore: Send + Sync {
    type Error: Error + Send + Sync + 'static;

    fn claim_task(
        &self,
        scope: &Scope,
        object_id: ObjectId,
        task_id: TaskId,
        owner: &str,
        lease_seconds: u32,
    ) -> impl Future<Output = Result<Option<TaskLeaseClaim>, Self::Error>> + Send;

    fn claim_next_task(
        &self,
        scope: &Scope,
        owner: &str,
        lease_seconds: u32,
    ) -> impl Future<Output = Result<Option<TaskLeaseClaim>, Self::Error>> + Send;

    fn heartbeat_task(
        &self,
        scope: &Scope,
        object_id: ObjectId,
        task_id: TaskId,
        owner: &str,
        fencing_token: u64,
        lease_seconds: u32,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Commit progress only while the exact Task lease is live.
    fn record_checkpoint_owned(
        &self,
        scope: &Scope,
        write: TaskCheckpointWrite<'_>,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;
}
