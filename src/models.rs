use std::num::NonZeroI32;
use std::num::NonZeroU32;
use std::time::Duration;

use chrono::DateTime;
use chrono::Utc;
use diesel::pg::data_types::PgInterval;
#[cfg(feature = "cron")]
use diesel::prelude::*;
use uuid::Uuid;

#[cfg(feature = "cron")]
use crate::cron::CronExpression;
use crate::error::SchedulerError;
use crate::ids::CommandKey;
use crate::ids::IdentifierError;
#[cfg(feature = "cron")]
use crate::ids::JobId;
use crate::ids::LockToken;
use crate::ids::QueueName;
#[cfg(feature = "cron")]
use crate::ids::ScheduleName;
use crate::ids::TaskId;
use crate::ids::TaskKey;
use crate::ids::TaskName;
use crate::ids::Topic;
use crate::ids::WorkerId;
#[cfg(feature = "cron")]
use crate::schema::scheduler_jobs;

/// Lifecycle state of a `queue_tasks` row (stored as TEXT).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStatus {
    /// Waiting for its `due_at` and a worker that serves its queue and name.
    Queued,
    /// Claimed; a worker holds its lease.
    Running,
    /// The handler succeeded. Terminal.
    Done,
    /// Failed permanently or used up its attempts. Terminal; replayable.
    Dead,
    /// Cancelled by an operator. Terminal; replayable.
    Cancelled,
}

/// Outcome recorded on a closed `queue_task_attempts` row (stored as TEXT).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttemptOutcome {
    /// The handler succeeded.
    Done,
    /// The handler failed and the task was requeued.
    Retry,
    /// The handler failed and the task was marked `dead`.
    Dead,
    /// The lease expired before the worker finished; the reaper closed the attempt.
    LeaseExpired,
    /// Released at shutdown. The attempt is not counted.
    Released,
    /// An operator cancelled the task while it ran.
    Cancelled,
}

/// A stored status/outcome string that matches no known variant.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown {kind}: {value:?}")]
pub struct ParseEnumError {
    pub(crate) kind: &'static str,
    pub(crate) value: String,
}

macro_rules! text_enum {
    ($ty:ident, $kind:literal, { $($variant:ident => $s:literal),+ $(,)? }) => {
        impl $ty {
            /// The value stored in the database.
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $s),+ }
            }

            /// Stored vocabulary for schema checks; not API.
            #[doc(hidden)]
            pub const STORED: &'static [&'static str] = &[$($s),+];
        }

        impl std::str::FromStr for $ty {
            type Err = ParseEnumError;
            fn from_str(s: &str) -> Result<Self, ParseEnumError> {
                match s {
                    $($s => Ok(Self::$variant),)+
                    other => Err(ParseEnumError { kind: $kind, value: other.to_owned() }),
                }
            }
        }
    };
}
pub(crate) use text_enum;

text_enum!(TaskStatus, "task status", {
    Queued => "queued", Running => "running", Done => "done", Dead => "dead",
    Cancelled => "cancelled",
});
text_enum!(AttemptOutcome, "attempt outcome", {
    Done => "done", Retry => "retry", Dead => "dead", LeaseExpired => "lease_expired",
    Released => "released", Cancelled => "cancelled",
});

/// How a finished task ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalStatus {
    /// The handler succeeded.
    Done,
    /// Failed permanently or used up its attempts; replayable.
    Dead,
    /// Cancelled by an operator; replayable.
    Cancelled,
}

/// A task's lifecycle state with the columns that state carries: an owner and lease
/// while running, a completion time once finished. Mirrors the `queue_tasks` CHECKs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskState {
    /// Waiting for its `due_at` and a worker that serves its queue and name.
    Queued,
    /// Claimed; a worker holds its lease.
    Running {
        /// The worker holding the lease.
        locked_by: WorkerId,
        /// Lease expiry.
        locked_until: DateTime<Utc>,
    },
    /// Done, dead or cancelled.
    Finished {
        /// How it ended.
        status: TerminalStatus,
        /// When it finished. Retention counts from here.
        completed_at: DateTime<Utc>,
    },
}

impl TaskState {
    /// The stored status.
    pub fn status(&self) -> TaskStatus {
        match self {
            Self::Queued => TaskStatus::Queued,
            Self::Running { .. } => TaskStatus::Running,
            Self::Finished { status, .. } => match status {
                TerminalStatus::Done => TaskStatus::Done,
                TerminalStatus::Dead => TaskStatus::Dead,
                TerminalStatus::Cancelled => TaskStatus::Cancelled,
            },
        }
    }

    /// Read boundary: every shape the `queue_tasks` CHECKs forbid is an `Invariant`.
    pub(crate) fn from_columns(
        status: &str,
        locked_by: Option<WorkerId>,
        locked_until: Option<DateTime<Utc>>,
        completed_at: Option<DateTime<Utc>>,
    ) -> Result<Self, SchedulerError> {
        let status: TaskStatus = status
            .parse()
            .map_err(|_| SchedulerError::Invariant("unknown task status"))?;
        let finished = |status, completed_at| Self::Finished {
            status,
            completed_at,
        };
        Ok(match (status, locked_by, locked_until, completed_at) {
            (TaskStatus::Queued, None, None, None) => Self::Queued,
            (TaskStatus::Running, Some(locked_by), Some(locked_until), None) => Self::Running {
                locked_by,
                locked_until,
            },
            (TaskStatus::Done, None, None, Some(at)) => finished(TerminalStatus::Done, at),
            (TaskStatus::Dead, None, None, Some(at)) => finished(TerminalStatus::Dead, at),
            (TaskStatus::Cancelled, None, None, Some(at)) => {
                finished(TerminalStatus::Cancelled, at)
            }
            _ => {
                return Err(SchedulerError::Invariant(
                    "task lock or completion columns do not match its status",
                ));
            }
        })
    }
}

/// Why a failed attempt closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureOutcome {
    /// The handler failed and the task was requeued.
    Retry,
    /// The handler failed permanently or used up its attempts.
    Dead,
    /// The lease expired before the worker finished; the reaper closed the attempt.
    LeaseExpired,
    /// An operator cancelled the task while it ran.
    Cancelled,
}

/// How an attempt closed. Every failure carries its diagnostic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptClose {
    /// The handler succeeded.
    Done,
    /// Released at shutdown. The attempt is not counted.
    Released,
    /// The attempt failed, was cancelled, or its lease expired.
    Failed {
        /// Why the attempt failed.
        outcome: FailureOutcome,
        /// The recorded diagnostic.
        error: String,
    },
}

impl AttemptClose {
    /// Stored vocabulary for schema checks; not API.
    #[doc(hidden)]
    pub const OUTCOME_STORED: &'static [&'static str] = AttemptOutcome::STORED;
}

/// Whether an attempt is still running. Mirrors the `queue_task_attempts` CHECKs that
/// `finished_at` and `outcome` are set together and that every failed close has an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptState {
    /// Still running.
    Open,
    /// Closed.
    Closed {
        /// When it closed.
        finished_at: DateTime<Utc>,
        /// How it closed, including the diagnostic for a failure.
        close: AttemptClose,
    },
}

impl AttemptState {
    /// Read boundary: an unknown outcome, a mismatched close shape, or only one of the
    /// `finished_at`/`outcome` pair set is an `Invariant`.
    pub(crate) fn from_columns(
        finished_at: Option<DateTime<Utc>>,
        outcome: Option<&str>,
        error: Option<String>,
    ) -> Result<Self, SchedulerError> {
        match (finished_at, outcome) {
            (None, None) if error.is_some() => {
                Err(SchedulerError::Invariant("an open attempt has an error"))
            }
            (None, None) => Ok(Self::Open),
            (Some(finished_at), Some(outcome)) => {
                let outcome: AttemptOutcome = outcome
                    .parse()
                    .map_err(|_| SchedulerError::Invariant("unknown attempt outcome"))?;
                let close = match (outcome, error) {
                    (AttemptOutcome::Done, None) => AttemptClose::Done,
                    (AttemptOutcome::Released, None) => AttemptClose::Released,
                    (AttemptOutcome::Retry, Some(error)) => AttemptClose::Failed {
                        outcome: FailureOutcome::Retry,
                        error,
                    },
                    (AttemptOutcome::Dead, Some(error)) => AttemptClose::Failed {
                        outcome: FailureOutcome::Dead,
                        error,
                    },
                    (AttemptOutcome::LeaseExpired, Some(error)) => AttemptClose::Failed {
                        outcome: FailureOutcome::LeaseExpired,
                        error,
                    },
                    (AttemptOutcome::Cancelled, Some(error)) => AttemptClose::Failed {
                        outcome: FailureOutcome::Cancelled,
                        error,
                    },
                    (AttemptOutcome::Done | AttemptOutcome::Released, Some(_)) => {
                        return Err(SchedulerError::Invariant(
                            "a done or released attempt has an error",
                        ));
                    }
                    (
                        AttemptOutcome::Retry
                        | AttemptOutcome::Dead
                        | AttemptOutcome::LeaseExpired
                        | AttemptOutcome::Cancelled,
                        None,
                    ) => {
                        return Err(SchedulerError::Invariant("a failed attempt has no error"));
                    }
                };
                Ok(Self::Closed { finished_at, close })
            }
            _ => Err(SchedulerError::Invariant(
                "attempt finished_at and outcome are not set together",
            )),
        }
    }
}

/// A task's current attempt (the one whose `lock_token` is the task's).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptRun {
    /// When it was claimed.
    pub started_at: DateTime<Utc>,
    /// Open or closed.
    pub state: AttemptState,
}

/// A task handed to a worker by `store::claim`.
#[derive(Debug, Clone)]
pub struct ClaimedTask {
    /// Ownership of this attempt; every later transition checks it.
    pub lease: TaskLease,
    /// The queue it was claimed from.
    pub queue: QueueName,
    /// The producer's idempotency key.
    pub task_key: TaskKey,
    /// Selects the handler.
    pub task_name: TaskName,
    /// The task's arguments as JSON.
    pub payload: serde_json::Value,
    /// Attempts allowed in total.
    pub max_attempts: MaxAttempts,
    /// When the task became due.
    pub due_at: DateTime<Utc>,
    /// Database time of the claim.
    pub claimed_at: DateTime<Utc>,
    /// Lease expiry as of the claim.
    pub locked_until: DateTime<Utc>,
}

/// What `store::retry` did with the task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryOutcome {
    /// Requeued; due again at `due_at` (PostgreSQL time).
    Queued {
        /// When the task is due again.
        due_at: DateTime<Utc>,
    },
    /// Attempts exhausted; the task is now dead.
    Dead,
}

/// A command written to `queue_outbox` atomically with task completion, keyed by the
/// completed task row.
#[derive(Debug, Clone)]
pub struct OutboxCommand {
    /// Unique across the outbox. Receivers deduplicate by it.
    pub command_key: CommandKey,
    /// Where the application's relay publishes the command.
    pub topic: Topic,
    /// The command body.
    pub payload: serde_json::Value,
}

/// A stored payload as read back: PostgreSQL accepts JSONB that `serde_json`
/// cannot parse (for example `1e500`), so reading must not fail on it.
#[derive(Debug, Clone, PartialEq)]
pub enum TaskPayload {
    /// The payload parsed.
    Json(serde_json::Value),
    /// The payload did not parse.
    Unreadable {
        /// The stored text, as PostgreSQL prints it.
        text: String,
        /// Why `serde_json` rejected it.
        error: String,
    },
}

impl TaskPayload {
    pub(crate) fn from_text(text: String) -> Self {
        match serde_json::from_str(&text) {
            Ok(v) => TaskPayload::Json(v),
            Err(e) => TaskPayload::Unreadable {
                error: e.to_string(),
                text,
            },
        }
    }
}

/// A stored task key as read back. `queue_tasks.task_key`'s identifier CHECK keeps out keys
/// that [`TaskKey`] rejects, but a database whose CHECK was dropped by hand can hold one, and
/// reading must not fail on it.
#[derive(Debug, Clone, PartialEq)]
pub enum StoredTaskKey {
    /// The key satisfies the identifier policy.
    Valid(TaskKey),
    /// The key does not.
    Invalid {
        /// The stored text.
        text: String,
        /// Why [`TaskKey`] rejected it.
        error: IdentifierError,
    },
}

impl StoredTaskKey {
    pub(crate) fn from_text(text: String) -> Self {
        match TaskKey::try_from(text.as_str()) {
            Ok(k) => StoredTaskKey::Valid(k),
            Err(error) => StoredTaskKey::Invalid { text, error },
        }
    }

    /// The key, or the raw text when it is invalid.
    pub fn as_str(&self) -> &str {
        match self {
            StoredTaskKey::Valid(k) => k.as_str(),
            StoredTaskKey::Invalid { text, .. } => text,
        }
    }
}

/// Every `queue_tasks` column as a domain type.
#[derive(Debug, Clone)]
pub struct TaskView {
    /// Row id.
    pub id: TaskId,
    /// The producer's idempotency key.
    pub task_key: StoredTaskKey,
    /// Selects the handler.
    pub task_name: TaskName,
    /// The queue it runs in.
    pub queue: QueueName,
    /// The task's arguments, or the raw text when it does not parse.
    pub payload: TaskPayload,
    /// Lifecycle state, with the lease while running and the completion time once finished.
    pub state: TaskState,
    /// Higher is claimed first, within its queue.
    pub priority: i32,
    /// Earliest time a worker may claim it.
    pub due_at: DateTime<Utc>,
    /// Attempts counted so far.
    pub attempts: u32,
    /// Attempts allowed in total.
    pub max_attempts: MaxAttempts,
    /// Fencing token of the latest claim.
    pub lock_token: LockToken,
    /// Message of the latest failure.
    pub last_error: Option<String>,
    /// When it was enqueued.
    pub created_at: DateTime<Utc>,
    /// When the row last changed.
    pub updated_at: DateTime<Utc>,
}

/// One `queue_task_attempts` row.
#[derive(Debug, Clone)]
pub struct Attempt {
    /// 1 for the first attempt.
    pub attempt_no: AttemptNo,
    /// Fencing token of the claim that started it.
    pub lock_token: LockToken,
    /// The worker that ran it.
    pub worker_id: WorkerId,
    /// When it was claimed.
    pub started_at: DateTime<Utc>,
    /// Open, or when and how it closed.
    pub state: AttemptState,
}

/// Proof of ownership of one claimed attempt; every worker-owned mutation is
/// guarded by it.
#[derive(Clone, PartialEq, Eq)]
pub struct TaskLease {
    installation_id: Uuid,
    task_id: TaskId,
    worker_id: WorkerId,
    lock_token: LockToken,
    attempt_no: AttemptNo,
}

impl std::fmt::Debug for TaskLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskLease")
            .field("task_id", &self.task_id)
            .field("worker_id", &self.worker_id)
            .field("lock_token", &"<redacted>")
            .field("attempt_no", &self.attempt_no)
            .finish()
    }
}

impl TaskLease {
    /// The claimed task.
    pub fn task_id(&self) -> TaskId {
        self.task_id
    }

    /// The worker that claimed it.
    pub fn worker_id(&self) -> &WorkerId {
        &self.worker_id
    }

    /// The claim's fencing token.
    pub fn lock_token(&self) -> LockToken {
        self.lock_token
    }

    /// Which attempt this is, from 1.
    pub fn attempt_no(&self) -> AttemptNo {
        self.attempt_no
    }

    pub(crate) fn installation_id(&self) -> Uuid {
        self.installation_id
    }

    /// Construct a lease from its parts. Crate-private so downstream code cannot forge a
    /// lease with an arbitrary worker, token or attempt.
    pub(crate) fn from_parts(
        installation_id: Uuid,
        task_id: TaskId,
        worker_id: WorkerId,
        lock_token: LockToken,
        attempt_no: AttemptNo,
    ) -> TaskLease {
        TaskLease {
            installation_id,
            task_id,
            worker_id,
            lock_token,
            attempt_no,
        }
    }
}

/// What one `store::reap_expired` pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReapSummary {
    /// Expired tasks put back to `queued`.
    pub requeued: usize,
    /// Expired tasks with no attempts left, marked `dead`.
    pub dead: usize,
}

/// Rows deleted by one `store::cleanup` pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CleanupSummary {
    /// `done` task rows deleted, with their attempts.
    pub done: usize,
    /// `dead` task rows deleted, with their attempts.
    pub dead: usize,
    /// `cancelled` task rows deleted, with their attempts.
    pub cancelled: usize,
    /// Published outbox rows deleted.
    pub outbox: usize,
}

impl CleanupSummary {
    /// Task rows deleted, over all three terminal statuses.
    #[must_use]
    pub fn tasks(&self) -> usize {
        self.done + self.dead + self.cancelled
    }

    /// Whether any status, or the outbox, deleted a full `batch`, so more may remain.
    #[must_use]
    pub fn any_full(&self, batch: NonZeroU32) -> bool {
        let full = |n: usize| u32::try_from(n).map_or(true, |n| n >= batch.get());
        full(self.done) || full(self.dead) || full(self.cancelled) || full(self.outbox)
    }
}

const DEFAULT_CLEANUP_BATCH: NonZeroU32 = NonZeroU32::new(1000).unwrap();

/// How long terminal rows are kept; `batch_size` bounds each delete statement.
///
/// Maintenance covers the whole schema: every scheduler on it deletes from the same tables. So
/// schedulers sharing a schema must use the same retention, and the shortest one sets every
/// producer's idempotency horizon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    /// How long `done` tasks are kept after completion; their `task_key` stays reserved for
    /// this long. Default 30 days.
    pub done: Duration,
    /// How long `dead` and `cancelled` tasks are kept after completion; their `task_key`
    /// stays reserved for this long. Default 30 days.
    pub dead: Duration,
    /// Published outbox rows are kept this long after creation, once published. Default 7 days.
    pub outbox_published: Duration,
    /// Most rows one delete statement removes. Default 1000. It also limits how many outbox
    /// rows one retention pass looks at: with the default `reaper_interval` of 20 s, at most 50
    /// a second. If tasks emit commands, start with 2 × the peak commands per second across the
    /// schema × `reaper_interval` in seconds, the same on every scheduler. Do not divide it
    /// between schedulers: their passes can overlap and look at the same rows.
    pub batch_size: NonZeroU32,
}

impl Default for Retention {
    fn default() -> Self {
        const DAY: u64 = 86_400;
        Self {
            done: Duration::from_secs(30 * DAY),
            dead: Duration::from_secs(30 * DAY),
            outbox_published: Duration::from_secs(7 * DAY),
            batch_size: DEFAULT_CLEANUP_BATCH,
        }
    }
}

impl Retention {
    /// Rejects a retention PostgreSQL cannot subtract from `now()`.
    pub(crate) fn check(&self) -> Result<(), SchedulerError> {
        if [self.done, self.dead, self.outbox_published]
            .iter()
            .any(|d| *d > MAX_DURATION)
        {
            return Err(SchedulerError::Config(
                "every retention duration must be at most 5 years".into(),
            ));
        }
        Ok(())
    }
}

/// Queued tasks of one queue, name and priority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueDepth {
    /// The queue.
    pub queue: QueueName,
    /// The task name.
    pub task_name: TaskName,
    /// The priority.
    pub priority: i32,
    /// Queued tasks in this group, due or not.
    pub queued: i64,
    /// Of `queued`, those whose `due_at` has passed.
    pub due: i64,
    /// Age of the oldest due task; `None` if none is due.
    pub oldest_due_age: Option<Duration>,
}

/// Point-in-time queue health from `store::queue_stats`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueStats {
    /// Tasks in `queued`, across all queues.
    pub queued: i64,
    /// Tasks in `running`.
    pub running: i64,
    /// Retained `done` tasks.
    pub done: i64,
    /// Retained `dead` tasks.
    pub dead: i64,
    /// Queued tasks whose `due_at` has passed.
    pub due: i64,
    /// Age of the oldest due task; `None` if none is due.
    pub oldest_due_age: Option<Duration>,
    /// Queued tasks broken down by queue, name and priority.
    pub depth: Vec<QueueDepth>,
    /// Outbox rows not yet published.
    pub outbox_unpublished: i64,
    /// Age of the oldest unpublished outbox row; `None` if there is none.
    pub oldest_unpublished_age: Option<Duration>,
}

/// `Duration` to a pure-microsecond PG interval, rounding a sub-microsecond part up so a
/// positive delay is never zero (zero stays zero). Fails on more than `i64::MAX`
/// microseconds, which no interval holds.
pub(crate) fn pg_interval(d: Duration) -> Result<PgInterval, SchedulerError> {
    i64::try_from(d.as_nanos().div_ceil(1000))
        .map(PgInterval::from_microseconds)
        .map_err(|_| SchedulerError::Config("duration too large for a PostgreSQL interval".into()))
}

/// PG interval to `Duration` (days count as 86 400 s); negative becomes zero.
pub(crate) fn interval_to_duration(iv: PgInterval) -> Duration {
    let micros = u64::try_from(iv.microseconds).unwrap_or(0);
    let days = u64::try_from(iv.days).unwrap_or(0);
    Duration::from_micros(micros) + Duration::from_secs(days * 86_400)
}

// ---------------------------------------------------------------------------
// Validated config types (input boundary)
// ---------------------------------------------------------------------------

/// Longest duration the scheduler accepts for any setting: 5 years (5 × 365 days). Every
/// duration becomes a PostgreSQL interval added to or subtracted from `now()`, and a far
/// larger one (such as `Duration::MAX`) fails each such statement with
/// "timestamp out of range".
pub(crate) const MAX_DURATION: Duration = Duration::from_secs(5 * 365 * 86_400);

/// How long a claim or heartbeat leases a task, in PostgreSQL time: from 1 microsecond to
/// 5 years, truncated to whole microseconds. Build one with `LeaseDuration::try_from(Duration::from_secs(60))`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseDuration(Duration);

/// Why a `Duration` was rejected as a [`LeaseDuration`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LeaseDurationError {
    /// Under 1 microsecond, which a PostgreSQL interval truncates to zero.
    #[error("lease_duration must be at least 1 microsecond")]
    BelowOneMicrosecond,
    /// Over 5 years.
    #[error("lease_duration must be at most 5 years")]
    AboveFiveYears,
}

impl TryFrom<Duration> for LeaseDuration {
    type Error = LeaseDurationError;
    fn try_from(d: Duration) -> Result<Self, LeaseDurationError> {
        if d.as_micros() == 0 {
            Err(LeaseDurationError::BelowOneMicrosecond)
        } else if d > MAX_DURATION {
            Err(LeaseDurationError::AboveFiveYears)
        } else {
            Ok(Self(Duration::new(d.as_secs(), d.subsec_micros() * 1000)))
        }
    }
}

/// Rounds `t` up to the next whole microsecond (PostgreSQL's `timestamptz` resolution), so
/// a stored due time is never earlier than the instant given. A whole microsecond is
/// returned unchanged. A leap-second instant (`:60.f`) is stored as the same fraction of
/// the following second, which is later and never earlier.
pub(crate) fn round_up_to_micros(t: DateTime<Utc>) -> Result<DateTime<Utc>, SchedulerError> {
    let rem = t.timestamp_subsec_nanos() % 1000;
    if rem == 0 {
        return Ok(t);
    }
    t.checked_add_signed(chrono::TimeDelta::nanoseconds(i64::from(1000 - rem)))
        .ok_or_else(|| {
            SchedulerError::Config(
                "instant is past the last whole microsecond chrono can hold".into(),
            )
        })
}

impl LeaseDuration {
    /// 60 seconds, the builder's default.
    pub(crate) const DEFAULT: Self = Self(Duration::from_secs(60));

    /// The lease length.
    pub fn get(self) -> Duration {
        self.0
    }
}

/// How many attempts a task gets before it is marked `dead`; at least 1. Build one
/// with `MaxAttempts::try_from(5u32)`. The default is 3.
///
/// A claim spends an attempt before its handler starts, so a task whose leases keep expiring can
/// go `dead` without its handler ever running. A shutdown release gives its attempt back.
//
// Private `NonZeroI32` with the invariant `>= 1`, enforced by every constructor — so the
// stored-`i32` conversion is total.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaxAttempts(NonZeroI32);

/// Why a value was rejected as a [`MaxAttempts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MaxAttemptsError {
    /// Zero, or a stored value that is not positive.
    #[error("max_attempts must be greater than zero")]
    NonPositive,
    /// Above `i32::MAX`, the largest value the database column holds.
    #[error("max_attempts exceeds i32::MAX")]
    TooLarge,
}

impl TryFrom<u32> for MaxAttempts {
    type Error = MaxAttemptsError;
    fn try_from(v: u32) -> Result<Self, MaxAttemptsError> {
        let i = i32::try_from(v).map_err(|_| MaxAttemptsError::TooLarge)?; // v > i32::MAX
        let nz = NonZeroI32::new(i).ok_or(MaxAttemptsError::NonPositive)?; // v == 0
        Ok(MaxAttempts(nz)) // i > 0: v is unsigned and non-zero
    }
}

/// Which attempt of a task this is, counted from 1.
//
// Private `NonZeroI32` with the invariant `>= 1`, like [`MaxAttempts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttemptNo(NonZeroI32);

/// Why a value was rejected as an [`AttemptNo`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AttemptNoError {
    /// Zero, or a stored value that is not positive.
    #[error("attempt_no must be greater than zero")]
    NonPositive,
    /// Above `i32::MAX`, the largest value the database column holds.
    #[error("attempt_no exceeds i32::MAX")]
    TooLarge,
}

impl TryFrom<u32> for AttemptNo {
    type Error = AttemptNoError;
    fn try_from(v: u32) -> Result<Self, AttemptNoError> {
        let i = i32::try_from(v).map_err(|_| AttemptNoError::TooLarge)?;
        NonZeroI32::new(i)
            .map(AttemptNo)
            .ok_or(AttemptNoError::NonPositive)
    }
}

impl AttemptNo {
    /// The first attempt.
    pub const FIRST: AttemptNo = AttemptNo(NonZeroI32::new(1).unwrap());

    /// Read boundary: parse the stored signed number. Rejects `<= 0`.
    pub(crate) fn from_db_i32(i: i32) -> Result<Self, AttemptNoError> {
        NonZeroI32::new(i)
            .filter(|n| n.get() > 0)
            .map(AttemptNo)
            .ok_or(AttemptNoError::NonPositive)
    }

    /// Total: the invariant guarantees `1..=i32::MAX`.
    #[cfg(test)]
    pub(crate) fn to_i32(self) -> i32 {
        self.0.get()
    }

    /// The attempt number, from 1.
    pub fn get(self) -> u32 {
        self.0.get().unsigned_abs()
    }
}

impl std::fmt::Display for AttemptNo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.get().fmt(f)
    }
}

impl MaxAttempts {
    pub(crate) const fn default_value() -> Self {
        Self(NonZeroI32::new(3).unwrap())
    }
    /// Read boundary: parse the stored signed count. Rejects `<= 0`.
    pub(crate) fn from_db_i32(i: i32) -> Result<Self, MaxAttemptsError> {
        NonZeroI32::new(i)
            .filter(|n| n.get() > 0)
            .map(MaxAttempts)
            .ok_or(MaxAttemptsError::NonPositive)
    }

    /// Total: the inner invariant guarantees `1..=i32::MAX`. No cast, no unwrap.
    pub(crate) fn to_i32(self) -> i32 {
        self.0.get()
    }

    /// The attempt count.
    //
    // Total: the inner is a validated `1..=i32::MAX`, so `i32::unsigned_abs` is an exact
    // i32->u32 — no `as` cast, no `unwrap`.
    pub fn get(self) -> u32 {
        self.0.get().unsigned_abs()
    }
}

#[cfg(test)]
mod task_enum_tests {
    use std::str::FromStr;

    use super::*;

    #[test]
    fn task_lease_debug_redacts_lock_token() {
        let lease = TaskLease::from_parts(
            Uuid::new_v4(),
            TaskId(1),
            WorkerId::try_from("w").unwrap(),
            LockToken(987654321),
            AttemptNo::FIRST,
        );
        let debug = format!("{lease:?}");
        assert!(!debug.contains("987654321"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
        assert!(
            debug.contains("w") && debug.contains("TaskLease"),
            "{debug}"
        );
    }

    #[test]
    fn status_round_trips() {
        for s in [
            TaskStatus::Queued,
            TaskStatus::Running,
            TaskStatus::Done,
            TaskStatus::Dead,
            TaskStatus::Cancelled,
        ] {
            assert_eq!(TaskStatus::from_str(s.as_str()), Ok(s));
        }
        assert!(TaskStatus::from_str("pending").is_err());
    }

    #[test]
    fn outcome_round_trips() {
        for o in [
            AttemptOutcome::Done,
            AttemptOutcome::Retry,
            AttemptOutcome::Dead,
            AttemptOutcome::LeaseExpired,
            AttemptOutcome::Released,
            AttemptOutcome::Cancelled,
        ] {
            assert_eq!(AttemptOutcome::from_str(o.as_str()), Ok(o));
        }
        assert_eq!(AttemptOutcome::LeaseExpired.as_str(), "lease_expired");
    }

    #[test]
    fn interval_conversions() {
        assert_eq!(
            interval_to_duration(pg_interval(Duration::from_millis(1500)).unwrap()),
            Duration::from_millis(1500)
        );
        assert_eq!(
            interval_to_duration(PgInterval::from_microseconds(-5)),
            Duration::ZERO
        );
        let day = PgInterval::new(0, 1, 0);
        assert_eq!(interval_to_duration(day), Duration::from_secs(86_400));
    }

    #[test]
    fn lease_duration_bounds() {
        assert_eq!(
            LeaseDuration::try_from(Duration::from_nanos(999)),
            Err(LeaseDurationError::BelowOneMicrosecond)
        );
        assert!(LeaseDuration::try_from(Duration::from_micros(1)).is_ok());
        assert_eq!(
            LeaseDuration::try_from(Duration::from_secs(157_680_001)),
            Err(LeaseDurationError::AboveFiveYears)
        );
    }

    #[test]
    fn round_up_to_micros_moves_forward_only() {
        let t = |s: &str| s.parse::<DateTime<Utc>>().unwrap();
        let want = t("2030-01-01T00:00:00.000001Z");
        assert_eq!(round_up_to_micros(want).unwrap(), want);
        assert_eq!(
            round_up_to_micros(t("2030-01-01T00:00:00.000000001Z")).unwrap(),
            want
        );
        assert_eq!(
            round_up_to_micros(t("2030-01-01T00:00:00.000000999Z")).unwrap(),
            want
        );
    }

    #[test]
    fn lease_duration_truncates_to_whole_microseconds() {
        assert_eq!(
            LeaseDuration::try_from(Duration::from_nanos(1_500))
                .unwrap()
                .get(),
            Duration::from_micros(1)
        );
        assert_eq!(
            LeaseDuration::try_from(Duration::from_micros(1))
                .unwrap()
                .get(),
            Duration::from_micros(1)
        );
    }

    #[test]
    fn pg_interval_rounds_up_to_the_microsecond() {
        for (ns, us) in [(0, 0), (1, 1), (1000, 1), (1001, 2)] {
            assert_eq!(
                pg_interval(Duration::from_nanos(ns)).unwrap().microseconds,
                us
            );
        }
    }

    #[test]
    fn pg_interval_rejects_what_it_cannot_represent() {
        assert!(pg_interval(Duration::MAX).is_err());
        assert_eq!(
            pg_interval(Duration::from_millis(1500))
                .unwrap()
                .microseconds,
            1_500_000
        );
    }
}

#[cfg(test)]
mod state_tests {
    use super::*;

    #[test]
    fn task_state_accepts_each_checked_shape() {
        let w = WorkerId::try_from("w").unwrap();
        let t = Utc::now();
        assert_eq!(
            TaskState::from_columns("queued", None, None, None).unwrap(),
            TaskState::Queued
        );
        assert!(matches!(
            TaskState::from_columns("running", Some(w), Some(t), None).unwrap(),
            TaskState::Running { .. }
        ));
        assert_eq!(
            TaskState::from_columns("cancelled", None, None, Some(t)).unwrap(),
            TaskState::Finished {
                status: TerminalStatus::Cancelled,
                completed_at: t
            }
        );
    }

    #[test]
    fn task_state_rejects_shapes_the_checks_forbid() {
        let t = Utc::now();
        for (s, by, until, done) in [
            ("running", None, Some(t), None),
            ("queued", None, None, Some(t)),
            ("done", None, None, None),
            ("pending", None, None, None),
        ] {
            let r = TaskState::from_columns(s, by, until, done);
            assert!(matches!(r, Err(SchedulerError::Invariant(_))), "{s}: {r:?}");
        }
    }

    #[test]
    fn attempt_state_pairs_finish_and_outcome() {
        let t = Utc::now();
        assert_eq!(
            AttemptState::from_columns(None, None, None).unwrap(),
            AttemptState::Open
        );
        assert!(AttemptState::from_columns(Some(t), None, None).is_err());
        assert!(AttemptState::from_columns(None, Some("done"), None).is_err());
        assert!(AttemptState::from_columns(None, None, Some("x".into())).is_err());
    }

    #[test]
    fn a_done_close_with_an_error_is_an_invariant() {
        let result =
            AttemptState::from_columns(Some(Utc::now()), Some("done"), Some("boom".to_owned()));
        assert!(matches!(result, Err(SchedulerError::Invariant(_))));
    }

    #[test]
    fn a_failure_close_without_an_error_is_an_invariant() {
        for outcome in ["retry", "dead", "lease_expired", "cancelled"] {
            let result = AttemptState::from_columns(Some(Utc::now()), Some(outcome), None);
            assert!(
                matches!(result, Err(SchedulerError::Invariant(_))),
                "{outcome}: {result:?}"
            );
        }
    }
}

#[cfg(test)]
mod max_attempts_tests {
    use super::MaxAttempts;
    use super::MaxAttemptsError;

    #[test]
    fn try_from_zero_is_non_positive() {
        assert_eq!(
            MaxAttempts::try_from(0u32),
            Err(MaxAttemptsError::NonPositive)
        );
    }

    #[test]
    fn try_from_above_i32_max_is_too_large() {
        let v = u32::try_from(i32::MAX).unwrap() + 1;
        assert_eq!(MaxAttempts::try_from(v), Err(MaxAttemptsError::TooLarge));
    }

    #[test]
    fn try_from_i32_max_is_accepted() {
        let m = MaxAttempts::try_from(u32::try_from(i32::MAX).unwrap()).expect("i32::MAX valid");
        assert_eq!(m.to_i32(), i32::MAX);
    }

    #[test]
    fn try_from_typical_round_trips() {
        assert_eq!(MaxAttempts::try_from(3u32).unwrap().to_i32(), 3);
    }

    #[test]
    fn from_db_rejects_non_positive() {
        assert_eq!(
            MaxAttempts::from_db_i32(0),
            Err(MaxAttemptsError::NonPositive)
        );
        assert_eq!(
            MaxAttempts::from_db_i32(-1),
            Err(MaxAttemptsError::NonPositive)
        );
    }

    #[test]
    fn from_db_accepts_positive() {
        assert_eq!(MaxAttempts::from_db_i32(3).unwrap().to_i32(), 3);
    }

    #[test]
    fn get_returns_u32() {
        assert_eq!(MaxAttempts::try_from(3u32).unwrap().get(), 3);
    }

    #[test]
    fn attempt_no_rejects_zero_and_above_i32_max() {
        use super::AttemptNo;
        use super::AttemptNoError;
        assert_eq!(AttemptNo::try_from(0u32), Err(AttemptNoError::NonPositive));
        assert_eq!(AttemptNo::try_from(u32::MAX), Err(AttemptNoError::TooLarge));
        assert_eq!(AttemptNo::from_db_i32(0), Err(AttemptNoError::NonPositive));
        assert_eq!(AttemptNo::from_db_i32(-1), Err(AttemptNoError::NonPositive));
        assert_eq!(AttemptNo::from_db_i32(2).unwrap().get(), 2);
        assert_eq!(AttemptNo::FIRST.get(), 1);
        assert_eq!(AttemptNo::try_from(7u32).unwrap().to_i32(), 7);
    }
}

#[cfg(feature = "cron")]
/// A job's operator pause state. Used at both the creation and read boundaries; it is
/// `Paused` exactly when the job has a `scheduler_job_pauses` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobLifecycle {
    /// Not paused by an operator. Whether occurrences run also depends on a rejection; see
    /// [`Job::materializes`].
    Active,
    /// Paused by an operator: creates no tasks. See [`Job::materializes`].
    Paused,
}

#[cfg(feature = "cron")]
/// A job's stored cron text, parsed. Only direct SQL can store text that does not parse.
#[derive(Debug, Clone)]
pub enum StoredCron {
    /// The text parses.
    Valid(CronExpression),
    /// The text does not parse; the materializer rejects such a job.
    Invalid {
        /// The stored text.
        text: String,
        /// The parser's message.
        error: String,
    },
}

#[cfg(feature = "cron")]
impl StoredCron {
    /// Parse text read back from `scheduler_jobs.cron_expression`.
    pub(crate) fn from_stored(text: String) -> Self {
        match CronExpression::parse_inner(text.clone()) {
            Ok(cron) => StoredCron::Valid(cron),
            Err(error) => StoredCron::Invalid { text, error },
        }
    }

    /// The stored text, whether or not it parses.
    pub fn as_str(&self) -> &str {
        match self {
            StoredCron::Valid(cron) => cron.as_str(),
            StoredCron::Invalid { text, .. } => text,
        }
    }
}

#[cfg(feature = "cron")]
/// Public domain projection of a `scheduler_jobs` row, its cursor, its pause and its rejection.
/// Every field is a domain type; `job_args` is intentionally omitted (reading is untyped —
/// the handler argument type is not recoverable from a runtime `TaskName`). Not
/// `Serialize`: it must not become an accidental wire contract.
#[derive(Debug, Clone)]
pub struct Job {
    /// Row id.
    pub id: JobId,
    /// The schedule's unique name.
    pub name: ScheduleName,
    /// The task each occurrence runs; many schedules may share one.
    pub task_name: TaskName,
    /// When it fires: the stored text, which only direct SQL can make unparseable.
    pub cron: StoredCron,
    /// Attempts each task it creates gets.
    pub max_attempts: MaxAttempts,
    /// The queue its tasks go to.
    pub queue: QueueName,
    /// Whether an operator paused it.
    pub lifecycle: JobLifecycle,
    /// Why the materializer rejected it (a `scheduler_job_rejections` row), if it did. A rejected
    /// job creates no tasks until `ensure_job` rewrites its definition; resuming it does not
    /// clear the rejection.
    pub rejection: Option<String>,
    /// The next occurrence to turn into a task: the job's cursor, in `scheduler_job_cursors`.
    pub next_run_at: DateTime<Utc>,
    /// When it was created.
    pub created_at: DateTime<Utc>,
    /// Changed by `ensure_job` (on every call, even one that changes nothing) and definition
    /// updates, never by the materializer, `reschedule`, pausing or resuming.
    pub updated_at: DateTime<Utc>,
}

#[cfg(feature = "cron")]
impl Job {
    /// Project a row whose cursor, pause state and rejection the caller read alongside it. The
    /// cron decodes to [`StoredCron::Invalid`] rather than failing; an invalid `max_attempts`
    /// is [`SchedulerError::CorruptJob`].
    pub(crate) fn from_row(
        row: SchedulerJob,
        next_run_at: DateTime<Utc>,
        lifecycle: JobLifecycle,
        rejection: Option<String>,
    ) -> Result<Self, SchedulerError> {
        let job_id = row.id;
        let max_attempts =
            MaxAttempts::from_db_i32(row.max_attempts).map_err(|e| SchedulerError::CorruptJob {
                job_id,
                source: e.into(),
            })?;
        Ok(Job {
            id: job_id,
            name: row.name,
            task_name: row.task_name,
            cron: StoredCron::from_stored(row.cron_expression),
            max_attempts,
            queue: row.queue,
            lifecycle,
            rejection,
            next_run_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }

    /// Whether the stored state lets the materializer create its tasks: not paused, not
    /// rejected, and a cron that parses.
    pub fn materializes(&self) -> bool {
        self.lifecycle == JobLifecycle::Active
            && self.rejection.is_none()
            && matches!(self.cron, StoredCron::Valid(_))
    }
}

#[cfg(feature = "cron")]
/// `scheduler_jobs` row as read: `job_args` is omitted so an unreadable value cannot break reads.
#[derive(Debug, Clone, Queryable, Selectable, Identifiable)]
#[diesel(table_name = scheduler_jobs)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct SchedulerJob {
    pub id: JobId,
    pub name: ScheduleName,
    pub task_name: TaskName,
    pub cron_expression: String,
    pub max_attempts: i32,
    pub queue: QueueName,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}
