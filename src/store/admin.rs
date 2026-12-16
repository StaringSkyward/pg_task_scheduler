//! Admin operations and their audit: single-task cancel, bulk actions, queue pauses, schedule
//! pause, resume and delete (`cron`), and the `queue_admin_actions` rows (with the tasks each
//! changed) and queries.

use std::num::NonZeroU32;
use std::time::Duration;

use chrono::DateTime;
use chrono::Utc;
#[cfg(feature = "cron")]
use diesel::OptionalExtension;
use diesel::sql_types;
use diesel_async::AnsiTransactionManager;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::TransactionManager;

use crate::error::SchedulerError;
use crate::ids::ActionReason;
use crate::ids::JobId;
use crate::ids::OperatorName;
use crate::ids::QueueName;
use crate::ids::ScheduleName;
use crate::ids::TaskId;
use crate::ids::TaskName;
#[cfg(feature = "cron")]
use crate::jobs::Applied;
use crate::models::ParseEnumError;
use crate::models::text_enum;
use crate::store::Count;
use crate::store::bounds::ACTION_TIMEOUT;
use crate::store::bounds::bounded;
use crate::store::bounds::require_autocommit;
use crate::store::bounds::set_timeouts;
use crate::store::browse::Page;
use crate::store::browse::lookahead;
use crate::store::browse::page;

/// What an operator did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdminActionKind {
    /// Moved `dead` or `cancelled` tasks back to `queued`.
    Replay,
    /// Cancelled `queued` or `running` tasks.
    Cancel,
    /// Paused a queue or a schedule.
    Pause,
    /// Resumed a queue or a schedule.
    Resume,
    /// Deleted a schedule.
    Delete,
}

text_enum!(AdminActionKind, "admin action", {
    Replay => "replay", Cancel => "cancel", Pause => "pause", Resume => "resume",
    Delete => "delete",
});

/// A single-task action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskAction {
    /// Moved the task back to `queued`.
    Replay,
    /// Cancelled the task.
    Cancel,
}

/// Which `last_error` values a bulk replay, or the failed list, matches.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ErrorFilter {
    /// Any `last_error`, or none.
    #[default]
    Any,
    /// Only tasks with no `last_error` (NULL).
    Missing,
    /// Only tasks whose `last_error` is exactly this text; `Exact("")` matches only `''`.
    Exact(String),
}

impl ErrorFilter {
    /// Stored vocabulary for schema checks; not API.
    #[doc(hidden)]
    pub const STORED: &'static [&'static str] = &["any", "missing", "exact"];

    /// The stored mode and the text the statements bind; the statements probe
    /// `queue_task_errors` for `Missing` and `Exact`.
    pub(crate) fn binds(&self) -> (&'static str, Option<&str>) {
        match self {
            Self::Any => ("any", None),
            Self::Missing => ("missing", None),
            Self::Exact(e) => ("exact", Some(e)),
        }
    }
}

/// A bulk action over a task name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BulkAction {
    /// Requeued dead and cancelled tasks whose `last_error` matches `error`.
    Replay {
        /// The `last_error` values the replay was limited to.
        error: ErrorFilter,
    },
    /// Cancelled queued and running tasks.
    Cancel,
}

/// A queue-wide action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueAction {
    /// Paused the queue.
    Pause,
    /// Resumed the queue.
    Resume,
}

/// A schedule action. With the `cron` feature, `pause_schedule`, `resume_schedule` and
/// `delete_schedule` write them; any build reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleAction {
    /// Paused the schedule.
    Pause,
    /// Resumed the schedule.
    Resume,
    /// Deleted the schedule.
    Delete,
}

/// What an admin action was aimed at; the shape the table's CHECK allows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminActionTarget {
    /// One task.
    Task {
        /// What was done.
        action: TaskAction,
        /// The task.
        task_id: TaskId,
        /// Its name.
        task_name: TaskName,
        /// Its queue.
        queue: QueueName,
    },
    /// Every matching task of a name, up to a bound.
    Bulk {
        /// What was done.
        action: BulkAction,
        /// The task name acted on.
        task_name: TaskName,
        /// Limited to this queue, or any queue when `None`.
        queue: Option<QueueName>,
        /// The action covered only tasks with `id <=` this.
        max_task_id: i64,
    },
    /// A whole queue.
    Queue {
        /// What was done.
        action: QueueAction,
        /// The queue.
        queue: QueueName,
    },
    /// A recurring schedule. It changes no task, so its `affected` is 0.
    Schedule {
        /// What was done.
        action: ScheduleAction,
        /// The schedule's job, which a delete removed.
        job_id: JobId,
        /// The schedule's name when the action ran.
        name: ScheduleName,
    },
}

/// One `queue_admin_actions` row.
#[derive(Debug, Clone)]
pub struct AdminAction {
    /// Row id.
    pub id: i64,
    /// What was done, and to what.
    pub target: AdminActionTarget,
    /// Tasks it changed: 1 for a single action; a bulk action's membership rows, counted up to
    /// the reader's count cap.
    pub affected: Count,
    /// Who did it, as the caller passed it.
    pub operator: String,
    /// Why, as the caller passed it.
    pub reason: String,
    /// When.
    pub at: DateTime<Utc>,
}

impl AdminAction {
    /// The stored action tag.
    pub fn kind(&self) -> AdminActionKind {
        match &self.target {
            AdminActionTarget::Task { action, .. } => match action {
                TaskAction::Replay => AdminActionKind::Replay,
                TaskAction::Cancel => AdminActionKind::Cancel,
            },
            AdminActionTarget::Bulk { action, .. } => match action {
                BulkAction::Replay { .. } => AdminActionKind::Replay,
                BulkAction::Cancel => AdminActionKind::Cancel,
            },
            AdminActionTarget::Queue { action, .. } => match action {
                QueueAction::Pause => AdminActionKind::Pause,
                QueueAction::Resume => AdminActionKind::Resume,
            },
            AdminActionTarget::Schedule { action, .. } => match action {
                ScheduleAction::Pause => AdminActionKind::Pause,
                ScheduleAction::Resume => AdminActionKind::Resume,
                ScheduleAction::Delete => AdminActionKind::Delete,
            },
        }
    }
}

#[derive(diesel::QueryableByName)]
struct ActionRow {
    #[diesel(sql_type = sql_types::BigInt)]
    id: i64,
    #[diesel(sql_type = sql_types::Text)]
    action: String,
    #[diesel(sql_type = sql_types::Nullable<sql_types::BigInt>)]
    task_id: Option<TaskId>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    task_name: Option<TaskName>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    queue: Option<QueueName>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    error_filter: Option<String>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    last_error_filter: Option<String>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::BigInt>)]
    max_task_id: Option<i64>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Uuid>)]
    job_id: Option<JobId>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    schedule_name: Option<ScheduleName>,
    #[diesel(sql_type = sql_types::BigInt)]
    affected: i64,
    #[diesel(sql_type = sql_types::Bool)]
    capped: bool,
    #[diesel(sql_type = sql_types::Text)]
    operator: String,
    #[diesel(sql_type = sql_types::Text)]
    reason: String,
    #[diesel(sql_type = sql_types::Timestamptz)]
    at: DateTime<Utc>,
}

impl TryFrom<ActionRow> for AdminAction {
    type Error = SchedulerError;
    fn try_from(r: ActionRow) -> Result<Self, SchedulerError> {
        let kind: AdminActionKind = r
            .action
            .parse()
            .map_err(|_: ParseEnumError| SchedulerError::Invariant("unknown admin action"))?;
        let bad = || SchedulerError::Invariant("admin action row violates its shape");
        let error = match (r.error_filter.as_deref(), r.last_error_filter) {
            (None, None) => None,
            (Some("any"), None) => Some(ErrorFilter::Any),
            (Some("missing"), None) => Some(ErrorFilter::Missing),
            (Some("exact"), Some(e)) => Some(ErrorFilter::Exact(e)),
            _ => return Err(bad()),
        };
        let schedule = match (r.job_id, r.schedule_name) {
            (None, None) => None,
            (Some(job_id), Some(name)) => Some((job_id, name)),
            _ => return Err(bad()),
        };
        let target = match (
            kind,
            r.task_id,
            r.task_name,
            r.queue,
            error,
            r.max_task_id,
            schedule,
        ) {
            (kind, None, None, None, None, None, Some((job_id, name))) => {
                let action = match kind {
                    AdminActionKind::Pause => ScheduleAction::Pause,
                    AdminActionKind::Resume => ScheduleAction::Resume,
                    AdminActionKind::Delete => ScheduleAction::Delete,
                    AdminActionKind::Replay | AdminActionKind::Cancel => return Err(bad()),
                };
                AdminActionTarget::Schedule {
                    action,
                    job_id,
                    name,
                }
            }
            (
                AdminActionKind::Pause | AdminActionKind::Resume,
                None,
                None,
                Some(queue),
                None,
                None,
                None,
            ) => {
                let action = if kind == AdminActionKind::Pause {
                    QueueAction::Pause
                } else {
                    QueueAction::Resume
                };
                AdminActionTarget::Queue { action, queue }
            }
            (
                AdminActionKind::Replay | AdminActionKind::Cancel,
                Some(task_id),
                Some(task_name),
                Some(queue),
                None,
                None,
                None,
            ) => AdminActionTarget::Task {
                action: if kind == AdminActionKind::Replay {
                    TaskAction::Replay
                } else {
                    TaskAction::Cancel
                },
                task_id,
                task_name,
                queue,
            },
            (
                AdminActionKind::Replay,
                None,
                Some(task_name),
                queue,
                Some(error),
                Some(max_task_id),
                None,
            ) => AdminActionTarget::Bulk {
                action: BulkAction::Replay { error },
                task_name,
                queue,
                max_task_id,
            },
            (
                AdminActionKind::Cancel,
                None,
                Some(task_name),
                queue,
                None,
                Some(max_task_id),
                None,
            ) => AdminActionTarget::Bulk {
                action: BulkAction::Cancel,
                task_name,
                queue,
                max_task_id,
            },
            _ => return Err(bad()),
        };
        Ok(Self {
            id: r.id,
            target,
            affected: Count {
                value: r.affected,
                capped: r.capped,
            },
            operator: r.operator,
            reason: r.reason,
            at: r.at,
        })
    }
}

// Binds: $1 count cap. A bulk action's `affected` counts its membership rows, reading at most
// the cap (capped when it reaches it, the admin UI's convention). A single action affects one.
macro_rules! select_actions {
    () => {
        "\
    SELECT a.id, a.action, a.task_id, \
           a.task_name, a.queue, a.error_filter, a.last_error_filter, a.max_task_id, \
           a.job_id, a.schedule_name, \
           CASE WHEN a.task_id IS NULL THEN c.n ELSE 1 END AS affected, \
           CASE WHEN a.task_id IS NULL THEN c.n >= $1 ELSE false END AS capped, \
           a.operator, a.reason, a.at \
    FROM queue_admin_actions a CROSS JOIN LATERAL (SELECT count(*) AS n FROM \
        (SELECT 1 FROM queue_admin_action_tasks m WHERE m.action_id = a.id LIMIT $1) s) c"
    };
}
const SELECT_ACTIONS: &str = select_actions!();

fn rows(rows: Vec<ActionRow>) -> Result<Vec<AdminAction>, SchedulerError> {
    rows.into_iter().map(AdminAction::try_from).collect()
}

/// Newest-first page of actions; pass the last id seen as `before` for the next page. Each
/// `affected` counts at most `count_cap` tasks.
pub async fn admin_actions(
    conn: &mut AsyncPgConnection,
    before: Option<i64>,
    limit: NonZeroU32,
    count_cap: NonZeroU32,
) -> Result<Vec<AdminAction>, SchedulerError> {
    rows(
        diesel::sql_query(format!(
            "{SELECT_ACTIONS} WHERE ($2::bigint IS NULL OR a.id < $2) ORDER BY a.id DESC LIMIT $3"
        ))
        .bind::<sql_types::BigInt, _>(i64::from(count_cap.get()))
        .bind::<sql_types::Nullable<sql_types::BigInt>, _>(before)
        .bind::<sql_types::BigInt, _>(i64::from(limit.get()))
        .get_results::<ActionRow>(conn)
        .await?,
    )
}

/// The action with this id, if there is one. Its `affected` counts at most `count_cap` tasks.
pub async fn admin_action(
    conn: &mut AsyncPgConnection,
    id: i64,
    count_cap: NonZeroU32,
) -> Result<Option<AdminAction>, SchedulerError> {
    let found = diesel::sql_query(format!("{SELECT_ACTIONS} WHERE a.id = $2"))
        .bind::<sql_types::BigInt, _>(i64::from(count_cap.get()))
        .bind::<sql_types::BigInt, _>(id)
        .get_results::<ActionRow>(conn)
        .await?;
    Ok(rows(found)?.pop())
}

/// Every action that changed the task, single or bulk, newest first. Each `affected` counts at
/// most `count_cap` tasks. This reads the whole history; [`task_actions_page`] reads it a page
/// at a time.
pub async fn task_actions(
    conn: &mut AsyncPgConnection,
    task_id: TaskId,
    count_cap: NonZeroU32,
) -> Result<Vec<AdminAction>, SchedulerError> {
    rows(
        diesel::sql_query(format!(
            "{SELECT_ACTIONS} WHERE a.id IN (\
                 SELECT id FROM queue_admin_actions WHERE task_id = $2 \
                 UNION ALL \
                 SELECT action_id FROM queue_admin_action_tasks WHERE task_id = $2\
             ) ORDER BY a.id DESC"
        ))
        .bind::<sql_types::BigInt, _>(i64::from(count_cap.get()))
        .bind::<sql_types::BigInt, _>(task_id)
        .get_results::<ActionRow>(conn)
        .await?,
    )
}

// Binds: $1 count cap, $2 task id, $3 action id (`i64::MAX` = first page), $4 limit. Each branch
// stops at the limit, and only the actions kept are counted. A branch means `task_id = $2 AND id <
// $3`, spelled so that only the (task_id, id) index gives its order: with the plain form the planner
// can walk the primary key instead, past every other task's newer actions.
#[doc(hidden)]
pub const TASK_ACTIONS_PAGE: &str = concat!(
    select_actions!(),
    " WHERE a.id IN (SELECT id FROM (\
         (SELECT id FROM queue_admin_actions \
          WHERE (task_id, id) < ($2, $3) AND task_id >= $2 \
          ORDER BY task_id DESC, id DESC LIMIT $4) \
         UNION ALL \
         (SELECT action_id FROM queue_admin_action_tasks \
          WHERE (task_id, action_id) < ($2, $3) AND task_id >= $2 \
          ORDER BY task_id DESC, action_id DESC LIMIT $4)) s ORDER BY id DESC LIMIT $4) ORDER BY a.id DESC"
);

/// The actions that changed the task, single or bulk, newest first. The cursor is the last
/// action's id. Each `affected` counts at most `count_cap` tasks.
pub async fn task_actions_page(
    conn: &mut AsyncPgConnection,
    task_id: TaskId,
    after: Option<i64>,
    limit: NonZeroU32,
    count_cap: NonZeroU32,
) -> Result<Page<AdminAction, i64>, SchedulerError> {
    let items = rows(
        diesel::sql_query(TASK_ACTIONS_PAGE)
            .bind::<sql_types::BigInt, _>(i64::from(count_cap.get()))
            .bind::<sql_types::BigInt, _>(task_id)
            .bind::<sql_types::BigInt, _>(after.unwrap_or(i64::MAX))
            .bind::<sql_types::BigInt, _>(lookahead(limit))
            .get_results::<ActionRow>(conn)
            .await?,
    )?;
    page(items, limit, |a, _| Ok(a.id))
}

/// How long a single cancel retries a row another transaction holds before reporting `Busy`.
const CANCEL_WAIT: Duration = Duration::from_secs(2);
const CANCEL_RETRY: Duration = Duration::from_millis(100);

/// What `cancel` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome {
    /// The task is now `cancelled`.
    Cancelled,
    /// Already terminal, or no such task.
    NotCancellable,
    /// Another transaction held the row (for example a handler inside `lock_owned`) for the
    /// whole wait; try again.
    Busy,
}

// One statement, never waiting on a row lock (SKIP LOCKED): the audit row names its task and
// commits with the transition. `busy` reads the statement's snapshot without a lock:
// queued or running there means the row was skipped (or changed after the snapshot), so the
// caller retries.
// The attempt is closed by upsert, not UPDATE: a claim that committed after this statement's
// snapshot, but before the row lock, inserted an attempt the snapshot cannot see; ON CONFLICT
// still finds it. A running task always has its attempt (the claim inserts both at once).
const CANCEL: &str = r#"
    WITH target AS (
        SELECT id, task_name, queue, status, attempts, lock_token, locked_by FROM queue_tasks
        WHERE id = $1 AND status IN ('queued', 'running')
        FOR UPDATE SKIP LOCKED
    ), act AS (
        INSERT INTO queue_admin_actions (action, task_id, task_name, queue, operator, reason)
        SELECT 'cancel', id, task_name, queue, $2, $3 FROM target
        RETURNING id
    ), closed AS (
        INSERT INTO queue_task_attempts
            (task_id, attempt_no, lock_token, worker_id, finished_at, outcome, error)
        SELECT id, attempts, lock_token, locked_by, statement_timestamp(), 'cancelled', 'cancelled by operator'
        FROM target WHERE status = 'running'
        ON CONFLICT (task_id, lock_token) DO UPDATE
        SET finished_at = excluded.finished_at, outcome = excluded.outcome,
            error = excluded.error
        WHERE queue_task_attempts.finished_at IS NULL
    ), cancelled AS (
        UPDATE queue_tasks t
        SET status = 'cancelled', locked_by = NULL, locked_until = NULL, completed_at = statement_timestamp(),
            updated_at = statement_timestamp()
        FROM target
        WHERE t.id = target.id
        RETURNING t.id
    )
    SELECT EXISTS (SELECT 1 FROM cancelled) AS cancelled,
           EXISTS (SELECT 1 FROM queue_tasks WHERE id = $1 AND status IN ('queued', 'running'))
               AS busy
"#;

#[derive(diesel::QueryableByName)]
struct CancelRow {
    #[diesel(sql_type = sql_types::Bool)]
    cancelled: bool,
    #[diesel(sql_type = sql_types::Bool)]
    busy: bool,
}

/// Cancel a queued or running task and audit it. A running task's attempt closes with outcome
/// `cancelled`, and its worker loses the lease at its next heartbeat. Never blocks on a row
/// lock: a row held elsewhere is retried every 100 ms for up to 2 s, then reported `Busy`.
///
/// Each try runs in its own transaction. A top-level call bounds its `lock_timeout`,
/// `statement_timeout` and `idle_in_transaction_session_timeout` by the time left of the 2 s
/// (at least 100 ms), keeping a stricter non-zero session value; a nested call sets none of
/// them. So the call takes at most about 2.1 s. A lock or statement timeout, such as a relation
/// lock held elsewhere, is a database error, not `Busy`.
///
#[doc = isolation_doc!()]
pub async fn cancel(
    conn: &mut AsyncPgConnection,
    id: TaskId,
    operator: &OperatorName,
    reason: &ActionReason,
) -> Result<CancelOutcome, SchedulerError> {
    let top_level = AnsiTransactionManager::transaction_manager_status_mut(conn)
        .transaction_depth()?
        .is_none();
    let deadline = tokio::time::Instant::now() + CANCEL_WAIT;
    loop {
        let row = conn
            .transaction::<CancelRow, SchedulerError, _>(async |c| {
                if top_level {
                    // At least CANCEL_RETRY: a last try started near the deadline would
                    // otherwise get a ~1 ms idle timeout, which can end the session between
                    // statements. The loop's wall time is at most CANCEL_WAIT + CANCEL_RETRY.
                    let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                    set_timeouts(c, left.max(CANCEL_RETRY)).await?;
                }
                Ok(diesel::sql_query(CANCEL)
                    .bind::<sql_types::BigInt, _>(id)
                    .bind::<sql_types::Text, _>(operator)
                    .bind::<sql_types::Text, _>(reason)
                    .get_result::<CancelRow>(c)
                    .await?)
            })
            .await?;
        if row.cancelled {
            return Ok(CancelOutcome::Cancelled);
        }
        if !row.busy {
            return Ok(CancelOutcome::NotCancellable);
        }
        if tokio::time::Instant::now() + CANCEL_RETRY > deadline {
            return Ok(CancelOutcome::Busy);
        }
        tokio::time::sleep(CANCEL_RETRY).await;
    }
}

/// Rows one bulk batch locks and changes.
pub const BULK_BATCH: i64 = 500;
/// How long a bulk call keeps starting batches.
pub const BULK_BUDGET: Duration = Duration::from_secs(10);

/// Which tasks a bulk action targets.
#[derive(Debug, Clone)]
pub struct BulkFilter {
    /// Only tasks with this name.
    pub task_name: TaskName,
    /// Any queue when `None`.
    pub queue: Option<QueueName>,
}

/// Why a bulk call stopped. Neither proves nothing matching is left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BulkStop {
    /// The budget ran out after a full batch; [`resume_bulk`] continues the same action.
    BudgetSpent,
    /// A batch came back short: the matches ran out, or rows locked by other work were
    /// skipped. Calling again (or resuming) catches the skipped ones.
    ShortBatch,
}

/// What one bulk call did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BulkOutcome {
    /// Tasks this call changed, exactly.
    pub affected: i64,
    /// Why the call stopped.
    pub stopped: BulkStop,
}

#[derive(diesel::QueryableByName)]
struct NewAction {
    #[diesel(sql_type = sql_types::BigInt)]
    id: i64,
    #[diesel(sql_type = sql_types::BigInt)]
    max_task_id: i64,
}

#[derive(diesel::QueryableByName)]
struct N {
    #[diesel(sql_type = sql_types::BigInt)]
    n: i64,
}

#[derive(diesel::QueryableByName)]
struct ReplayBatch {
    #[diesel(sql_type = sql_types::BigInt)]
    n: i64,
    #[diesel(sql_type = sql_types::Array<sql_types::BigInt>)]
    ids: Vec<i64>,
}

// Binds: $1 task_name, $2 queue (NULL = any), $3 max_task_id, $4 action id, $5 batch size.
// Locks up to a batch of candidates only, as `REPLAY_BATCH` does. Its membership check can
// predate commits made after its snapshot, so `CANCEL_BATCH_APPLY` rechecks it, and the status,
// in a later statement whose READ COMMITTED snapshot does. A task the action already changed is
// skipped (the anti-join), so a replay by another operator mid-sweep is not cancelled again.
// The status test is `status = 'queued' OR status = 'running'`, never `IN (..)`: only the OR
// form matches the partial indexes on queued and running rows (a BitmapOr over
// queue_tasks_due_idx and queue_tasks_expired_lease_idx). `IN` plans as a seq scan over every
// retained row (performance::bulk_cancel_batch_reads_only_live_rows).
// ponytail: no index finds live rows by task_name, because enqueue must not maintain a new index
// (docs/AdminUI.md §3.10); this reads every queued and running row and filters by name. Add one
// only if enqueue can afford it.
#[doc(hidden)]
pub const CANCEL_BATCH: &str = r#"
    WITH target AS (
        SELECT id FROM queue_tasks
        WHERE id <= $3 AND task_name = $1 AND ($2::text IS NULL OR queue = $2)
          AND (status = 'queued' OR status = 'running')
          AND NOT EXISTS (SELECT 1 FROM queue_admin_action_tasks m
                          WHERE m.action_id = $4 AND m.task_id = queue_tasks.id)
        LIMIT $5
        FOR UPDATE SKIP LOCKED
    )
    SELECT count(*) AS n, coalesce(array_agg(id), '{}'::bigint[]) AS ids FROM target
"#;

// Binds: $1 locked ids (`CANCEL_BATCH`), $2 action id. Rechecks the status and action membership
// in this statement's snapshot, then makes the same transition as `CANCEL`, including the
// attempt upsert (only for rows that are running when this statement reads them; a claim may
// have committed after the lock statement's snapshot). The cancelled tasks become the action's
// membership rows, so the audit never drifts from what was applied.
#[doc(hidden)]
pub const CANCEL_BATCH_APPLY: &str = r#"
    WITH target AS (
        SELECT id, status, attempts, lock_token, locked_by FROM queue_tasks
        WHERE id = ANY($1)
          AND status IN ('queued', 'running')
          AND NOT EXISTS (SELECT 1 FROM queue_admin_action_tasks m
                          WHERE m.action_id = $2 AND m.task_id = queue_tasks.id)
    ), closed AS (
        INSERT INTO queue_task_attempts
            (task_id, attempt_no, lock_token, worker_id, finished_at, outcome, error)
        SELECT id, attempts, lock_token, locked_by, statement_timestamp(), 'cancelled', 'cancelled by operator'
        FROM target WHERE status = 'running'
        ON CONFLICT (task_id, lock_token) DO UPDATE
        SET finished_at = excluded.finished_at, outcome = excluded.outcome,
            error = excluded.error
        WHERE queue_task_attempts.finished_at IS NULL
    ), cancelled AS (
        UPDATE queue_tasks t
        SET status = 'cancelled', locked_by = NULL, locked_until = NULL, completed_at = statement_timestamp(),
            updated_at = statement_timestamp()
        FROM target
        WHERE t.id = target.id
        RETURNING t.id
    ), member AS (
        INSERT INTO queue_admin_action_tasks (action_id, action, task_id)
        SELECT $2, 'cancel', id FROM cancelled
    )
    SELECT count(*) AS n FROM cancelled
"#;

// Binds: $1 task_name, $2 queue, $3 error mode and $4 its text (`ErrorFilter::binds`),
// $5 max_task_id, $6 action id, $7 batch size. Locks up to a batch of candidates only. Its
// error and membership checks can predate commits made after its snapshot, so
// `REPLAY_BATCH_APPLY` rechecks them in a later statement whose READ COMMITTED snapshot does.
// Exact's OFFSET 0 blocks a hashed subplan so its error lookup uses queue_task_errors_pkey.
#[doc(hidden)]
pub const REPLAY_BATCH: &str = r#"
    WITH target AS (
        SELECT id FROM queue_tasks t
        WHERE id <= $5 AND task_name = $1 AND ($2::text IS NULL OR queue = $2)
          AND status IN ('dead', 'cancelled')
          AND ($3::text = 'any' OR ($3 = 'missing' AND NOT EXISTS (
                   SELECT 1 FROM queue_task_errors e WHERE e.task_id = t.id))
               OR ($3 = 'exact' AND EXISTS (
                   SELECT 1 FROM queue_task_errors e WHERE e.task_id = t.id AND e.last_error = $4
                   OFFSET 0)))
          AND NOT EXISTS (SELECT 1 FROM queue_admin_action_tasks m
                          WHERE m.action_id = $6 AND m.task_id = t.id)
        LIMIT $7
        FOR UPDATE SKIP LOCKED
    )
    SELECT count(*) AS n, coalesce(array_agg(id), '{}'::bigint[]) AS ids FROM target
"#;

// Binds: $1 locked ids (`REPLAY_BATCH`), $2 error mode, $3 its text, $4 action id. Rechecks the
// status, error filter and action membership in this statement's snapshot, then mirrors
// `queue::REPLAY`'s column updates. The changed tasks become the action's membership rows,
// their errors go, and each wakes a worker. As in `CANCEL_BATCH`, the anti-join skips the ones
// the action already changed, so a replayed task that fails or is cancelled again is not
// replayed twice by one action.
#[doc(hidden)]
pub const REPLAY_BATCH_APPLY: &str = r#"
    WITH target AS (
        SELECT id FROM queue_tasks t
        WHERE id = ANY($1)
          AND status IN ('dead', 'cancelled')
          AND ($2::text = 'any' OR ($2 = 'missing' AND NOT EXISTS (
                   SELECT 1 FROM queue_task_errors e WHERE e.task_id = t.id))
               OR ($2 = 'exact' AND EXISTS (
                   SELECT 1 FROM queue_task_errors e WHERE e.task_id = t.id AND e.last_error = $3
                   OFFSET 0)))
          AND NOT EXISTS (SELECT 1 FROM queue_admin_action_tasks m
                          WHERE m.action_id = $4 AND m.task_id = t.id)
    ), replayed AS (
        UPDATE queue_tasks t
        SET status = 'queued', attempts = 0, due_at = statement_timestamp(), locked_by = NULL,
            lock_token = lock_token + 1, locked_until = NULL,
            completed_at = NULL, updated_at = statement_timestamp()
        FROM target
        WHERE t.id = target.id
        RETURNING t.id
    ), member AS (
        INSERT INTO queue_admin_action_tasks (action_id, action, task_id)
        SELECT $4, 'replay', id FROM replayed
    ), cleared AS (
        DELETE FROM queue_task_errors e USING replayed r WHERE e.task_id = r.id
    )
    SELECT count(*) AS n FROM (SELECT id, pg_notify('queue_available', '') FROM replayed) notified
"#;

/// Record a bulk action and return its id, without running a batch.
///
/// `start_bulk` records `max_task_id`: the highest task id visible to its statement. Each batch,
/// on the first run or a Continue, re-evaluates visibility and eligibility. It changes tasks with
/// `id <= max_task_id` that it can see and that match the filter when it runs, each at most once
/// per action. So a task with an earlier id whose producer commits after the start can enter a
/// later batch. So can a task that starts matching after the start, such as one that dies during a
/// bulk replay. A bulk action authorizes "matching tasks up to this id, as the sweep reaches them",
/// not "the tasks eligible when I confirmed". That would need the target ids stored at confirmation,
/// which this crate does not do.
///
/// This call and [`resume_bulk`] require an autocommit connection: each batch must commit on its
/// own for the id to stay a valid handle. They return [`SchedulerError::Config`] when diesel-async
/// reports an open transaction. The check sees only transactions opened through diesel-async's API
/// (`conn.transaction`, `begin_test_transaction`); a `BEGIN` sent as raw SQL goes undetected, and
/// the caller must not use one.
///
/// The action insert runs in a transaction whose `lock_timeout`, `statement_timeout` and
/// `idle_in_transaction_session_timeout` are 30 s, keeping a stricter non-zero session value.
pub async fn start_bulk(
    conn: &mut AsyncPgConnection,
    action: &BulkAction,
    filter: &BulkFilter,
    operator: &OperatorName,
    reason: &ActionReason,
) -> Result<i64, SchedulerError> {
    require_autocommit(conn, "bulk actions require")?;
    let (kind, (mode, text)) = match action {
        BulkAction::Replay { error } => {
            let (mode, text) = error.binds();
            (AdminActionKind::Replay, (Some(mode), text))
        }
        BulkAction::Cancel => (AdminActionKind::Cancel, (None, None)),
    };
    let act = bounded(conn, ACTION_TIMEOUT, async |c| {
        Ok(diesel::sql_query(
            "INSERT INTO queue_admin_actions (action, task_name, queue, error_filter, \
                 last_error_filter, max_task_id, operator, reason) \
             SELECT $1, $2, $3, $4, $5, coalesce(max(id), 0), $6, $7 FROM queue_tasks \
             RETURNING id, max_task_id",
        )
        .bind::<sql_types::Text, _>(kind.as_str())
        .bind::<sql_types::Text, _>(&filter.task_name)
        .bind::<sql_types::Nullable<sql_types::Text>, _>(&filter.queue)
        .bind::<sql_types::Nullable<sql_types::Text>, _>(mode)
        .bind::<sql_types::Nullable<sql_types::Text>, _>(text)
        .bind::<sql_types::Text, _>(operator)
        .bind::<sql_types::Text, _>(reason)
        .get_result::<NewAction>(c)
        .await?)
    })
    .await?;
    Ok(act.id)
}

/// Batches of the action `act` until one comes back short, or `budget` is spent after a full
/// batch.
async fn run_batches(
    conn: &mut AsyncPgConnection,
    act: &NewAction,
    filter: &BulkFilter,
    action: &BulkAction,
    budget: Duration,
) -> Result<BulkOutcome, SchedulerError> {
    let started = tokio::time::Instant::now();
    let mut affected = 0;
    loop {
        // `locked` is the batch the lock statement took; `n` is what the apply replayed after
        // rechecking, which can be fewer. The batch ends short when the lock came back short.
        let (n, locked) = match action {
            BulkAction::Replay { error } => {
                let (mode, text) = error.binds();
                // The lock statement's snapshot can predate failures that commit while it
                // scans, so the apply statement rechecks in a later snapshot. READ COMMITTED
                // guarantees it is a fresh one even if the session default is REPEATABLE READ.
                conn.build_transaction()
                    .read_committed()
                    .run::<(i64, i64), SchedulerError, _>(async |conn| {
                        set_timeouts(conn, ACTION_TIMEOUT).await?;
                        let locked = diesel::sql_query(REPLAY_BATCH)
                            .bind::<sql_types::Text, _>(&filter.task_name)
                            .bind::<sql_types::Nullable<sql_types::Text>, _>(&filter.queue)
                            .bind::<sql_types::Text, _>(mode)
                            .bind::<sql_types::Nullable<sql_types::Text>, _>(text)
                            .bind::<sql_types::BigInt, _>(act.max_task_id)
                            .bind::<sql_types::BigInt, _>(act.id)
                            .bind::<sql_types::BigInt, _>(BULK_BATCH)
                            .get_result::<ReplayBatch>(conn)
                            .await?;
                        if locked.ids.is_empty() {
                            return Ok((0, locked.n));
                        }
                        let applied = diesel::sql_query(REPLAY_BATCH_APPLY)
                            .bind::<sql_types::Array<sql_types::BigInt>, _>(&locked.ids)
                            .bind::<sql_types::Text, _>(mode)
                            .bind::<sql_types::Nullable<sql_types::Text>, _>(text)
                            .bind::<sql_types::BigInt, _>(act.id)
                            .get_result::<N>(conn)
                            .await?;
                        Ok((applied.n, locked.n))
                    })
                    .await?
            }
            BulkAction::Cancel => {
                // Lock, then recheck in a later snapshot, as replay does.
                conn.build_transaction()
                    .read_committed()
                    .run::<(i64, i64), SchedulerError, _>(async |conn| {
                        set_timeouts(conn, ACTION_TIMEOUT).await?;
                        let locked = diesel::sql_query(CANCEL_BATCH)
                            .bind::<sql_types::Text, _>(&filter.task_name)
                            .bind::<sql_types::Nullable<sql_types::Text>, _>(&filter.queue)
                            .bind::<sql_types::BigInt, _>(act.max_task_id)
                            .bind::<sql_types::BigInt, _>(act.id)
                            .bind::<sql_types::BigInt, _>(BULK_BATCH)
                            .get_result::<ReplayBatch>(conn)
                            .await?;
                        if locked.ids.is_empty() {
                            return Ok((0, locked.n));
                        }
                        let applied = diesel::sql_query(CANCEL_BATCH_APPLY)
                            .bind::<sql_types::Array<sql_types::BigInt>, _>(&locked.ids)
                            .bind::<sql_types::BigInt, _>(act.id)
                            .get_result::<N>(conn)
                            .await?;
                        Ok((applied.n, locked.n))
                    })
                    .await?
            }
        };
        affected += n;
        let stopped = if locked < BULK_BATCH {
            BulkStop::ShortBatch
        } else if started.elapsed() >= budget {
            BulkStop::BudgetSpent
        } else {
            continue;
        };
        return Ok(BulkOutcome { affected, stopped });
    }
}

/// Continue the bulk replay or cancel `action_id` with more batches of [`BULK_BATCH`], for at
/// most `budget` (checked after each full batch). `None` means no bulk action has that id. The
/// outcome's `affected` counts this call only. Rows locked elsewhere are skipped.
///
/// `start_bulk` records `max_task_id`: the highest task id visible to its statement. Each batch,
/// on the first run or a Continue, re-evaluates visibility and eligibility. It changes tasks with
/// `id <= max_task_id` that it can see and that match the filter when it runs, each at most once
/// per action. So a task with an earlier id whose producer commits after the start can enter a
/// later batch. So can a task that starts matching after the start, such as one that dies during a
/// bulk replay. A bulk action authorizes "matching tasks up to this id, as the sweep reaches them",
/// not "the tasks eligible when I confirmed". That would need the target ids stored at confirmation,
/// which this crate does not do.
///
/// This call and [`start_bulk`] require an autocommit connection: each batch must commit on its
/// own for the id to stay a valid handle. They return [`SchedulerError::Config`] when diesel-async
/// reports an open transaction. The check sees only transactions opened through diesel-async's API
/// (`conn.transaction`, `begin_test_transaction`); a `BEGIN` sent as raw SQL goes undetected, and
/// the caller must not use one.
///
/// The action lookup and each batch run in transactions whose `lock_timeout`,
/// `statement_timeout` and `idle_in_transaction_session_timeout` are 30 s, keeping a stricter
/// non-zero session value. `budget` only decides whether another batch starts.
///
/// It takes no operator: every batch is audited under the one who started the action, whoever
/// calls this. The admin UI lets only that operator continue an action. A direct caller that needs
/// the same rule reads [`admin_action`] and compares its `operator` first.
pub async fn resume_bulk(
    conn: &mut AsyncPgConnection,
    action_id: i64,
    budget: Duration,
) -> Result<Option<BulkOutcome>, SchedulerError> {
    require_autocommit(conn, "bulk actions require")?;
    // Only the target is read; a cap of 1 keeps its count to one index probe.
    let found = bounded(conn, ACTION_TIMEOUT, async |c| {
        admin_action(c, action_id, NonZeroU32::MIN).await
    })
    .await?;
    let Some(AdminAction {
        target:
            AdminActionTarget::Bulk {
                action,
                task_name,
                queue,
                max_task_id,
            },
        ..
    }) = found
    else {
        return Ok(None);
    };
    let act = NewAction {
        id: action_id,
        max_task_id,
    };
    let filter = BulkFilter { task_name, queue };
    run_batches(conn, &act, &filter, &action, budget)
        .await
        .map(Some)
}

// Binds: $1 task_name, $2 queue (NULL = any), $3 cap. Same selection, and the same OR form
// for the same reason, as `CANCEL_BATCH`.
#[doc(hidden)]
pub const COUNT_CANCELLABLE: &str = "\
    SELECT count(*) AS n FROM (SELECT 1 FROM queue_tasks \
    WHERE task_name = $1 AND ($2::text IS NULL OR queue = $2) \
      AND (status = 'queued' OR status = 'running') LIMIT $3) s";

// Binds: $1 task_name, $2 queue (NULL = any), $3 error mode and $4 its text, $5 cap. Same
// selection as `REPLAY_BATCH`.
#[doc(hidden)]
pub const COUNT_REPLAYABLE: &str = "\
    SELECT count(*) AS n FROM (SELECT 1 FROM queue_tasks t \
    WHERE task_name = $1 AND ($2::text IS NULL OR queue = $2) \
      AND status IN ('dead', 'cancelled') \
      AND ($3::text = 'any' OR ($3 = 'missing' AND NOT EXISTS (\
           SELECT 1 FROM queue_task_errors e WHERE e.task_id = t.id)) \
           OR ($3 = 'exact' AND EXISTS (\
           SELECT 1 FROM queue_task_errors e WHERE e.task_id = t.id AND e.last_error = $4))) \
    LIMIT $5) s";

/// How many tasks a bulk cancel of `filter` would match, counting at most `cap`.
pub async fn count_cancellable(
    conn: &mut AsyncPgConnection,
    filter: &BulkFilter,
    cap: NonZeroU32,
) -> Result<i64, SchedulerError> {
    Ok(diesel::sql_query(COUNT_CANCELLABLE)
        .bind::<sql_types::Text, _>(&filter.task_name)
        .bind::<sql_types::Nullable<sql_types::Text>, _>(&filter.queue)
        .bind::<sql_types::BigInt, _>(i64::from(cap.get()))
        .get_result::<N>(conn)
        .await?
        .n)
}

/// How many tasks a bulk replay of `filter` with `error` would match, counting at most `cap`.
pub async fn count_replayable(
    conn: &mut AsyncPgConnection,
    filter: &BulkFilter,
    error: &ErrorFilter,
    cap: NonZeroU32,
) -> Result<i64, SchedulerError> {
    let (mode, text) = error.binds();
    Ok(diesel::sql_query(COUNT_REPLAYABLE)
        .bind::<sql_types::Text, _>(&filter.task_name)
        .bind::<sql_types::Nullable<sql_types::Text>, _>(&filter.queue)
        .bind::<sql_types::Text, _>(mode)
        .bind::<sql_types::Nullable<sql_types::Text>, _>(text)
        .bind::<sql_types::BigInt, _>(i64::from(cap.get()))
        .get_result::<N>(conn)
        .await?
        .n)
}

/// A paused queue.
#[derive(Debug, Clone, diesel::QueryableByName)]
pub struct QueuePause {
    /// The paused queue.
    #[diesel(sql_type = sql_types::Text)]
    pub queue: QueueName,
    /// Who paused it.
    #[diesel(sql_type = sql_types::Text)]
    pub operator: String,
    /// Why.
    #[diesel(sql_type = sql_types::Text)]
    pub reason: String,
    /// When.
    #[diesel(sql_type = sql_types::Timestamptz)]
    pub paused_at: DateTime<Utc>,
}

// The pause row references its audit action, so the action goes first. When the queue is already
// paused the row is not inserted and `pause_queue` rolls the action back.
const PAUSE_ACTION: &str = r#"
    INSERT INTO queue_admin_actions (action, queue, operator, reason)
    VALUES ('pause', $1, $2, $3) RETURNING id
"#;

const PAUSE: &str = r#"
    INSERT INTO queue_pauses (queue, action_id) VALUES ($1, $2)
    ON CONFLICT (queue) DO NOTHING RETURNING queue
"#;

const RESUME: &str = r#"
    WITH resumed AS (
        DELETE FROM queue_pauses WHERE queue = $1 RETURNING queue
    ), act AS (
        INSERT INTO queue_admin_actions (action, queue, operator, reason)
        SELECT 'resume', queue, $2, $3 FROM resumed
    )
    SELECT count(*) > 0 AS changed FROM (SELECT pg_notify('queue_available', '') FROM resumed) notified
"#;

#[derive(diesel::QueryableByName)]
struct IdRow {
    #[diesel(sql_type = sql_types::BigInt)]
    id: i64,
}

/// Why the pause transaction ended early: the sentinel rolls the audit row back.
enum PauseAbort {
    AlreadyPaused,
    Failed(SchedulerError),
}

impl From<diesel::result::Error> for PauseAbort {
    fn from(e: diesel::result::Error) -> Self {
        Self::Failed(e.into())
    }
}

#[derive(diesel::QueryableByName)]
struct ChangedRow {
    #[diesel(sql_type = sql_types::Bool)]
    changed: bool,
}

/// Stop every worker claiming from `queue`; running tasks finish. `true` if newly paused.
///
/// A top-level call bounds its `lock_timeout`, `statement_timeout` and
/// `idle_in_transaction_session_timeout` to 30 s, keeping a stricter non-zero session value; a
/// nested call sets none of them.
///
#[doc = isolation_doc!()]
pub async fn pause_queue(
    conn: &mut AsyncPgConnection,
    queue: &QueueName,
    operator: &OperatorName,
    reason: &ActionReason,
) -> Result<bool, SchedulerError> {
    let top_level = AnsiTransactionManager::transaction_manager_status_mut(conn)
        .transaction_depth()?
        .is_none();
    let paused = conn
        .transaction::<(), PauseAbort, _>(async |c| {
            if top_level {
                set_timeouts(c, ACTION_TIMEOUT)
                    .await
                    .map_err(PauseAbort::Failed)?;
            }
            let action = diesel::sql_query(PAUSE_ACTION)
                .bind::<sql_types::Text, _>(queue)
                .bind::<sql_types::Text, _>(operator)
                .bind::<sql_types::Text, _>(reason)
                .get_result::<IdRow>(c)
                .await?;
            let inserted = diesel::sql_query(PAUSE)
                .bind::<sql_types::Text, _>(queue)
                .bind::<sql_types::BigInt, _>(action.id)
                .execute(c)
                .await?;
            if inserted == 0 {
                return Err(PauseAbort::AlreadyPaused);
            }
            Ok(())
        })
        .await;
    match paused {
        Ok(()) => Ok(true),
        Err(PauseAbort::AlreadyPaused) => Ok(false),
        Err(PauseAbort::Failed(e)) => Err(e),
    }
}

/// Let workers claim from `queue` again and wake them. `true` if it was paused.
///
/// A top-level call bounds its `lock_timeout`, `statement_timeout` and
/// `idle_in_transaction_session_timeout` to 30 s, keeping a stricter non-zero session value; a
/// nested call sets none of them.
///
#[doc = isolation_doc!()]
pub async fn resume_queue(
    conn: &mut AsyncPgConnection,
    queue: &QueueName,
    operator: &OperatorName,
    reason: &ActionReason,
) -> Result<bool, SchedulerError> {
    let top_level = AnsiTransactionManager::transaction_manager_status_mut(conn)
        .transaction_depth()?
        .is_none();
    conn.transaction::<bool, SchedulerError, _>(async |c| {
        if top_level {
            set_timeouts(c, ACTION_TIMEOUT).await?;
        }
        Ok(diesel::sql_query(RESUME)
            .bind::<sql_types::Text, _>(queue)
            .bind::<sql_types::Text, _>(operator)
            .bind::<sql_types::Text, _>(reason)
            .get_result::<ChangedRow>(c)
            .await?
            .changed)
    })
    .await
}

/// Every paused queue, ordered by queue.
pub async fn paused_queues(
    conn: &mut AsyncPgConnection,
) -> Result<Vec<QueuePause>, SchedulerError> {
    Ok(diesel::sql_query(
        "SELECT p.queue, a.operator, a.reason, a.at AS paused_at \
         FROM queue_pauses p JOIN queue_admin_actions a ON a.id = p.action_id \
         ORDER BY p.queue",
    )
    .get_results::<QueuePause>(conn)
    .await?)
}

#[cfg(feature = "cron")]
#[derive(diesel::QueryableByName)]
struct ScheduleRow {
    #[diesel(sql_type = sql_types::Text)]
    name: ScheduleName,
}

/// One transaction: lock job `id` (`FOR UPDATE`) and read its name, apply `action` as
/// `jobs::pause`, `jobs::resume` or `jobs::delete` does, and on `Changed` only insert the
/// audit row. A top-level call bounds its timeouts at 30 s, as `pause_queue` does.
#[cfg(feature = "cron")]
async fn schedule_action(
    conn: &mut AsyncPgConnection,
    id: JobId,
    action: ScheduleAction,
    operator: &OperatorName,
    reason: &ActionReason,
) -> Result<Applied, SchedulerError> {
    let top_level = AnsiTransactionManager::transaction_manager_status_mut(conn)
        .transaction_depth()?
        .is_none();
    conn.transaction::<Applied, SchedulerError, _>(async |c| {
        if top_level {
            set_timeouts(c, ACTION_TIMEOUT).await?;
        }
        let Some(job) =
            diesel::sql_query("SELECT name FROM scheduler_jobs WHERE id = $1 FOR UPDATE")
                .bind::<sql_types::Uuid, _>(id)
                .get_result::<ScheduleRow>(c)
                .await
                .optional()?
        else {
            return Ok(Applied::NotFound);
        };
        let (applied, kind) = match action {
            ScheduleAction::Pause => (
                crate::jobs::write_pause(c, id, true).await?,
                AdminActionKind::Pause,
            ),
            ScheduleAction::Resume => (
                crate::jobs::write_pause(c, id, false).await?,
                AdminActionKind::Resume,
            ),
            ScheduleAction::Delete => (crate::jobs::delete(c, id).await?, AdminActionKind::Delete),
        };
        if applied == Applied::Changed {
            diesel::sql_query(
                "INSERT INTO queue_admin_actions (action, job_id, schedule_name, operator, reason) \
                 VALUES ($1, $2, $3, $4, $5)",
            )
            .bind::<sql_types::Text, _>(kind.as_str())
            .bind::<sql_types::Uuid, _>(id)
            .bind::<sql_types::Text, _>(&job.name)
            .bind::<sql_types::Text, _>(operator)
            .bind::<sql_types::Text, _>(reason)
            .execute(c)
            .await?;
        }
        Ok(applied)
    })
    .await
}

/// Pause schedule `id` as [`jobs::pause`](crate::jobs::pause) does, and audit it: the job is
/// locked, its pause row added, and a `queue_admin_actions` row naming the job, the schedule,
/// the operator and the reason inserted, in one transaction. `Unchanged` (already paused) and
/// `NotFound` write no audit row. A failed audit insert rolls the pause back.
///
/// A top-level call bounds its `lock_timeout`, `statement_timeout` and
/// `idle_in_transaction_session_timeout` to 30 s, keeping a stricter non-zero session value; a
/// nested call sets none of them.
///
#[doc = isolation_doc!()]
#[cfg(feature = "cron")]
pub async fn pause_schedule(
    conn: &mut AsyncPgConnection,
    id: JobId,
    operator: &OperatorName,
    reason: &ActionReason,
) -> Result<Applied, SchedulerError> {
    schedule_action(conn, id, ScheduleAction::Pause, operator, reason).await
}

/// Resume schedule `id` as [`jobs::resume`](crate::jobs::resume) does (a rejection stays), and
/// audit it as [`pause_schedule`] does. `Unchanged` (not paused) and `NotFound` write no audit
/// row.
///
/// A top-level call bounds its `lock_timeout`, `statement_timeout` and
/// `idle_in_transaction_session_timeout` to 30 s, keeping a stricter non-zero session value; a
/// nested call sets none of them.
///
#[doc = isolation_doc!()]
#[cfg(feature = "cron")]
pub async fn resume_schedule(
    conn: &mut AsyncPgConnection,
    id: JobId,
    operator: &OperatorName,
    reason: &ActionReason,
) -> Result<Applied, SchedulerError> {
    schedule_action(conn, id, ScheduleAction::Resume, operator, reason).await
}

/// Delete schedule `id` as [`jobs::delete`](crate::jobs::delete) does, and audit it as
/// [`pause_schedule`] does. The audit row has no foreign key to the job, so it outlives the
/// schedule. `NotFound` writes no audit row.
///
/// A top-level call bounds its `lock_timeout`, `statement_timeout` and
/// `idle_in_transaction_session_timeout` to 30 s, keeping a stricter non-zero session value; a
/// nested call sets none of them.
///
#[doc = isolation_doc!()]
#[cfg(feature = "cron")]
pub async fn delete_schedule(
    conn: &mut AsyncPgConnection,
    id: JobId,
    operator: &OperatorName,
    reason: &ActionReason,
) -> Result<Applied, SchedulerError> {
    schedule_action(conn, id, ScheduleAction::Delete, operator, reason).await
}
