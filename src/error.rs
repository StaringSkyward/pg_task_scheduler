//! Crate error types.

use crate::ids::EffectName;
use crate::ids::IdentifierError;
#[cfg(feature = "cron")]
use crate::ids::JobId;
use crate::ids::TaskId;
use crate::ids::TaskKey;
use crate::ids::TaskName;
#[cfg(feature = "cron")]
use crate::models::MaxAttemptsError;
use crate::pool::PoolError;

/// The error type of every fallible scheduler, store and enqueue operation.
#[derive(Debug, thiserror::Error)]
pub enum SchedulerError {
    /// A query failed.
    #[error("database error: {0}")]
    Database(#[from] diesel::result::Error),
    /// The connection pool could not hand out a connection.
    #[error("connection pool error: {0}")]
    Pool(#[source] PoolError),
    /// A cron expression did not parse.
    #[cfg(feature = "cron")]
    #[error("cron parse error: {0}")]
    Cron(String),
    /// [`SchedulerBuilder::build`](crate::SchedulerBuilder::build) rejected a setting, or (with
    /// `cron`) `store::materialize_due_jobs` was called inside a transaction that is not READ
    /// COMMITTED.
    #[error("configuration error: {0}")]
    Config(String),
    /// A string was not a valid [`TaskName`], [`TaskKey`], [`QueueName`](crate::QueueName),
    /// [`WorkerId`](crate::WorkerId), [`EffectName`], [`Topic`](crate::Topic),
    /// [`CommandKey`](crate::CommandKey) or (with `cron`) `ScheduleName`.
    #[error("invalid identifier: {0}")]
    Identifier(#[from] IdentifierError),
    /// A handler registration was rejected.
    #[error(transparent)]
    Register(#[from] RegisterError),
    /// Task arguments or an outbox payload failed to serialize or deserialize.
    #[error("serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    /// A structural guarantee was violated (should be impossible); surfaced loudly.
    #[error("invariant violated: {0}")]
    Invariant(&'static str),
    /// Concurrent changes invalidated a bounded retry loop on every pass; retry the call.
    #[error("concurrent changes kept invalidating the operation: {0}")]
    Contention(&'static str),
    /// A page cursor cannot advance (its position would overflow).
    #[error("invalid cursor: {0}")]
    InvalidCursor(&'static str),
    /// A typed producer's arguments decode back as a different value than the caller's: JSON
    /// cannot represent them (a non-finite `f64` is written as `null`), or PostgreSQL's JSONB
    /// normalizes a number (`1e18` reads back as an integer). Nothing is written.
    #[error("task arguments change meaning when stored as JSON")]
    PayloadNotPreserved,
    /// The same `task_key` was enqueued with a different task name or different arguments.
    #[error("idempotency conflict for task key {}", .0.as_str())]
    IdempotencyConflict(TaskKey),
    /// The task key starts with the prefix reserved for schedule occurrences.
    #[error("task key {} starts with the reserved prefix \"schedule:\"", .0.as_str())]
    ReservedTaskKey(TaskKey),
    /// The task already recorded this effect with a different command key, topic or payload.
    #[error("outbox conflict: effect {} of task key {} already exists with different content", .effect_name.as_str(), .task_key.as_str())]
    OutboxConflict {
        /// The task's key.
        task_key: TaskKey,
        /// The effect whose stored content differs.
        effect_name: EffectName,
    },
    /// A worker-owned mutation matched no row: the lease was lost or expired.
    #[error("lost ownership of task {0:?}")]
    LostOwnership(TaskId),
    /// A persisted `scheduler_jobs` row failed to project into a domain `Job`
    /// because a stored value violates an invariant the scheduler guarantees on
    /// write (e.g. the row was edited directly in SQL).
    #[cfg(feature = "cron")]
    #[error("corrupt job row {job_id:?}: {source}")]
    CorruptJob {
        /// The schedule whose row is corrupt.
        job_id: JobId,
        /// Which stored value is invalid.
        #[source]
        source: CorruptJobRow,
    },
}

/// Why a stored `scheduler_jobs` row failed to project into a domain `Job`. Each
/// arm is a value the scheduler guarantees on write, so reaching one means the row
/// was corrupted.
#[cfg(feature = "cron")]
#[derive(Debug, thiserror::Error)]
pub enum CorruptJobRow {
    /// The stored cron expression does not parse; holds the parser's message.
    #[error("unparseable cron: {0}")]
    Cron(String),
    /// The stored `max_attempts` is not positive.
    #[error(transparent)]
    MaxAttempts(#[from] MaxAttemptsError),
}

/// A handler was already registered for this task name.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("a handler is already registered for task name {}", .0.as_str())]
pub struct DuplicateTaskName(pub TaskName);

/// Why `SchedulerBuilder::register` rejected a registration.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RegisterError {
    /// The task name is not a valid identifier.
    #[error(transparent)]
    Name(#[from] IdentifierError),
    /// A handler is already registered for the name.
    #[error(transparent)]
    Duplicate(#[from] DuplicateTaskName),
}

/// The error a task handler returns. It says what happens to the task next:
/// [`retry`](Self::retry), [`permanent`](Self::permanent) or
/// [`interrupted`](Self::interrupted). These are the only ways to make one: there is no
/// `From` conversion, so `?` needs an explicit `.map_err(TaskError::retry)` or
/// `.map_err(TaskError::permanent)`.
///
/// ```compile_fail
/// use pg_task_scheduler::TaskError;
/// async fn h() -> Result<(), TaskError> {
///     serde_json::from_str::<i32>("x")?;
///     Ok(())
/// }
/// ```
///
/// For [`retry`](Self::retry) and [`permanent`](Self::permanent), `Display` is the cause's and is
/// what gets stored in `queue_task_errors.last_error`; [`source`](std::error::Error::source) is the
/// cause's own source, so an error chain does not repeat the message. [`cause`](Self::cause) returns
/// the cause itself, to downcast. An interrupted error displays `interrupted` and has no cause.
#[derive(Debug)]
pub struct TaskError {
    kind: Kind,
}

#[derive(Debug)]
pub(crate) enum Kind {
    Retry(Box<dyn std::error::Error + Send + Sync>),
    Permanent(Box<dyn std::error::Error + Send + Sync>),
    Interrupted,
}

impl TaskError {
    /// Marks the task `dead` now, whatever attempts remain. The cause (a `String`, a `&str` or
    /// any error) is displayed in `last_error`.
    pub fn permanent(cause: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self {
            kind: Kind::Permanent(cause.into()),
        }
    }

    /// Requeues the task with exponential backoff and jitter, or marks it `dead` once
    /// `max_attempts` is used up. The cause is displayed in `last_error`.
    pub fn retry(cause: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self {
            kind: Kind::Retry(cause.into()),
        }
    }

    /// Return from a handler that stopped because `ctx.cancellation` fired during shutdown: the
    /// task is released without counting the attempt. Outside shutdown it is retried like `retry`.
    pub fn interrupted() -> Self {
        Self {
            kind: Kind::Interrupted,
        }
    }

    /// The cause this error was made from, for downcasting; `None` when interrupted.
    pub fn cause(&self) -> Option<&(dyn std::error::Error + Send + Sync + 'static)> {
        match &self.kind {
            Kind::Retry(cause) | Kind::Permanent(cause) => Some(&**cause),
            Kind::Interrupted => None,
        }
    }

    /// Whether the task will be tried again: true for [`retry`](Self::retry) and
    /// [`interrupted`](Self::interrupted).
    pub fn is_retryable(&self) -> bool {
        matches!(&self.kind, Kind::Retry(_) | Kind::Interrupted)
    }

    /// Whether this was made by [`interrupted`](Self::interrupted).
    pub fn is_interrupted(&self) -> bool {
        matches!(&self.kind, Kind::Interrupted)
    }

    pub(crate) fn into_kind(self) -> Kind {
        self.kind
    }
}

impl std::fmt::Display for TaskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.kind {
            Kind::Retry(cause) | Kind::Permanent(cause) => std::fmt::Display::fmt(cause, f),
            Kind::Interrupted => f.write_str("interrupted"),
        }
    }
}

impl std::error::Error for TaskError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.kind {
            Kind::Retry(cause) | Kind::Permanent(cause) => cause.source(),
            Kind::Interrupted => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_error_keeps_a_typed_cause() {
        let e = TaskError::retry(std::io::Error::other("disk"));
        assert!(e.is_retryable());
        assert_eq!(e.to_string(), "disk");
        assert!(std::error::Error::source(&e).is_none());
        assert!(
            e.cause()
                .unwrap()
                .downcast_ref::<std::io::Error>()
                .is_some()
        );
        assert_eq!(TaskError::permanent("x").to_string(), "x");
    }

    #[test]
    fn pool_error_keeps_its_source() {
        let e = SchedulerError::Pool(Box::new(std::io::Error::other("x")));
        let source = std::error::Error::source(&e).unwrap();
        assert!(source.downcast_ref::<std::io::Error>().is_some());
        assert_eq!(e.to_string(), "connection pool error: x");
    }

    #[test]
    fn task_error_retry_flag() {
        assert!(TaskError::retry("e").is_retryable());
        assert!(!TaskError::permanent("e").is_retryable());
        assert_eq!(TaskError::permanent("e").to_string(), "e");
    }

    #[test]
    fn task_error_interrupted() {
        let e = TaskError::interrupted();
        assert!(e.is_interrupted() && e.is_retryable());
        assert!(!TaskError::retry("e").is_interrupted());
        assert!(!TaskError::permanent("e").is_interrupted());
        assert_eq!(e.to_string(), "interrupted");
    }

    #[test]
    fn interrupted_has_no_cause() {
        assert!(TaskError::interrupted().cause().is_none());
    }

    #[cfg(feature = "cron")]
    #[test]
    fn corrupt_job_row_from_max_attempts() {
        let e: CorruptJobRow = MaxAttemptsError::NonPositive.into();
        assert!(e.to_string().contains("max_attempts"));
    }
}
