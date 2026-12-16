use std::num::NonZeroU32;

use chrono::DateTime;
use chrono::Utc;
use diesel::pg::data_types::PgInterval;
use diesel::sql_types;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

use super::browse::Page;
use super::browse::lookahead;
use super::browse::page;
use crate::error::SchedulerError;
use crate::ids::LockToken;
use crate::ids::QueueName;
use crate::ids::TaskId;
use crate::ids::TaskName;
use crate::ids::WorkerId;
use crate::models::Attempt;
use crate::models::AttemptNo;
use crate::models::AttemptState;
use crate::models::MaxAttempts;
use crate::models::QueueDepth;
use crate::models::QueueStats;
use crate::models::StoredTaskKey;
use crate::models::TaskPayload;
use crate::models::TaskState;
use crate::models::TaskView;
use crate::models::interval_to_duration;

#[derive(diesel::QueryableByName)]
struct TaskRow {
    #[diesel(sql_type = sql_types::BigInt)]
    id: TaskId,
    #[diesel(sql_type = sql_types::Text)]
    task_key: String,
    #[diesel(sql_type = sql_types::Text)]
    task_name: TaskName,
    #[diesel(sql_type = sql_types::Text)]
    queue: QueueName,
    #[diesel(sql_type = sql_types::Text)]
    payload: String,
    #[diesel(sql_type = sql_types::Text)]
    status: String,
    #[diesel(sql_type = sql_types::Integer)]
    priority: i32,
    #[diesel(sql_type = sql_types::Timestamptz)]
    due_at: DateTime<Utc>,
    #[diesel(sql_type = sql_types::Integer)]
    attempts: i32,
    #[diesel(sql_type = sql_types::Integer)]
    max_attempts: i32,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    locked_by: Option<WorkerId>,
    #[diesel(sql_type = sql_types::BigInt)]
    lock_token: LockToken,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Timestamptz>)]
    locked_until: Option<DateTime<Utc>>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    last_error: Option<String>,
    #[diesel(sql_type = sql_types::Timestamptz)]
    created_at: DateTime<Utc>,
    #[diesel(sql_type = sql_types::Timestamptz)]
    updated_at: DateTime<Utc>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Timestamptz>)]
    completed_at: Option<DateTime<Utc>>,
}

#[derive(diesel::QueryableByName)]
struct AttemptRow {
    #[diesel(sql_type = sql_types::Integer)]
    attempt_no: i32,
    #[diesel(sql_type = sql_types::BigInt)]
    lock_token: LockToken,
    #[diesel(sql_type = sql_types::Text)]
    worker_id: WorkerId,
    #[diesel(sql_type = sql_types::Timestamptz)]
    started_at: DateTime<Utc>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Timestamptz>)]
    finished_at: Option<DateTime<Utc>>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    outcome: Option<String>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    error: Option<String>,
}

/// Read one task, or `None` if it does not exist.
pub async fn task(
    conn: &mut AsyncPgConnection,
    id: TaskId,
) -> Result<Option<TaskView>, SchedulerError> {
    let row = diesel::sql_query(
        "SELECT t.id, t.task_key::text AS task_key, t.task_name, t.queue, p.payload::text AS payload, \
         t.status, t.priority, t.due_at, t.attempts, t.max_attempts, t.locked_by, t.lock_token, \
         t.locked_until, e.last_error, t.created_at, t.updated_at, t.completed_at \
         FROM queue_tasks t JOIN queue_task_payloads p ON p.task_id = t.id \
         LEFT JOIN queue_task_errors e ON e.task_id = t.id WHERE t.id = $1",
    )
    .bind::<sql_types::BigInt, _>(id)
    .get_results::<TaskRow>(conn)
    .await?
    .pop();
    row.map(|r| {
        Ok(TaskView {
            id: r.id,
            task_key: StoredTaskKey::from_text(r.task_key),
            task_name: r.task_name,
            queue: r.queue,
            payload: TaskPayload::from_text(r.payload),
            state: TaskState::from_columns(&r.status, r.locked_by, r.locked_until, r.completed_at)?,
            priority: r.priority,
            due_at: r.due_at,
            attempts: u32::try_from(r.attempts)
                .map_err(|_| SchedulerError::Invariant("stored attempts is negative"))?,
            max_attempts: MaxAttempts::from_db_i32(r.max_attempts)
                .map_err(|_| SchedulerError::Invariant("stored max_attempts is not positive"))?,
            lock_token: r.lock_token,
            last_error: r.last_error,
            created_at: r.created_at,
            updated_at: r.updated_at,
        })
    })
    .transpose()
}

impl TryFrom<AttemptRow> for Attempt {
    type Error = SchedulerError;
    fn try_from(r: AttemptRow) -> Result<Self, SchedulerError> {
        Ok(Attempt {
            attempt_no: AttemptNo::from_db_i32(r.attempt_no)
                .map_err(|_| SchedulerError::Invariant("stored attempt_no is not positive"))?,
            lock_token: r.lock_token,
            worker_id: r.worker_id,
            started_at: r.started_at,
            state: AttemptState::from_columns(r.finished_at, r.outcome.as_deref(), r.error)?,
        })
    }
}

/// Attempt history of a task, oldest claim first. This reads all of it: releases and replays
/// have no limit, so it can be long. [`attempts_page`] reads it a page at a time.
pub async fn attempts(
    conn: &mut AsyncPgConnection,
    id: TaskId,
) -> Result<Vec<Attempt>, SchedulerError> {
    diesel::sql_query(
        "SELECT attempt_no, lock_token, worker_id, started_at, finished_at, outcome, error \
         FROM queue_task_attempts WHERE task_id = $1 ORDER BY lock_token",
    )
    .bind::<sql_types::BigInt, _>(id)
    .get_results::<AttemptRow>(conn)
    .await?
    .into_iter()
    .map(Attempt::try_from)
    .collect()
}

// Binds: $1 task id, $2 lock_token (`i64::MAX` = first page), $3 limit.
#[doc(hidden)]
pub const ATTEMPTS_PAGE: &str = "\
    SELECT attempt_no, lock_token, worker_id, started_at, finished_at, outcome, error \
    FROM queue_task_attempts WHERE task_id = $1 AND lock_token < $2 \
    ORDER BY lock_token DESC LIMIT $3";

/// A task's attempts, newest claim first. The cursor is the last attempt's lock token, which
/// never repeats for a task; `attempt_no` restarts at each replay.
pub async fn attempts_page(
    conn: &mut AsyncPgConnection,
    id: TaskId,
    after: Option<LockToken>,
    limit: NonZeroU32,
) -> Result<Page<Attempt, LockToken>, SchedulerError> {
    let items = diesel::sql_query(ATTEMPTS_PAGE)
        .bind::<sql_types::BigInt, _>(id)
        .bind::<sql_types::BigInt, _>(after.unwrap_or(LockToken(i64::MAX)))
        .bind::<sql_types::BigInt, _>(lookahead(limit))
        .get_results::<AttemptRow>(conn)
        .await?
        .into_iter()
        .map(Attempt::try_from)
        .collect::<Result<_, _>>()?;
    page(items, limit, |a, _| Ok(a.lock_token))
}

#[derive(diesel::QueryableByName)]
struct CountsRow {
    #[diesel(sql_type = sql_types::BigInt)]
    queued: i64,
    #[diesel(sql_type = sql_types::BigInt)]
    running: i64,
    #[diesel(sql_type = sql_types::BigInt)]
    done: i64,
    #[diesel(sql_type = sql_types::BigInt)]
    dead: i64,
    #[diesel(sql_type = sql_types::BigInt)]
    due: i64,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Interval>)]
    oldest_due_age: Option<PgInterval>,
}

#[derive(diesel::QueryableByName)]
struct DepthRow {
    #[diesel(sql_type = sql_types::Text)]
    queue: QueueName,
    #[diesel(sql_type = sql_types::Text)]
    task_name: TaskName,
    #[diesel(sql_type = sql_types::Integer)]
    priority: i32,
    #[diesel(sql_type = sql_types::BigInt)]
    queued: i64,
    #[diesel(sql_type = sql_types::BigInt)]
    due: i64,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Interval>)]
    oldest_due_age: Option<PgInterval>,
}

#[derive(diesel::QueryableByName)]
struct OutboxStatsRow {
    #[diesel(sql_type = sql_types::BigInt)]
    unpublished: i64,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Interval>)]
    oldest_age: Option<PgInterval>,
}

/// Queue counts, per-name depth and outbox backlog.
pub async fn queue_stats(conn: &mut AsyncPgConnection) -> Result<QueueStats, SchedulerError> {
    // ponytail: full scan of retained rows; keep a counter table if this gets slow
    let c = diesel::sql_query(
        "SELECT count(*) FILTER (WHERE status = 'queued') AS queued, \
                count(*) FILTER (WHERE status = 'running') AS running, \
                count(*) FILTER (WHERE status = 'done') AS done, \
                count(*) FILTER (WHERE status = 'dead') AS dead, \
                count(*) FILTER (WHERE status = 'queued' AND due_at <= now()) AS due, \
                now() - min(due_at) FILTER (WHERE status = 'queued' AND due_at <= now()) \
                    AS oldest_due_age \
         FROM queue_tasks",
    )
    .get_result::<CountsRow>(conn)
    .await?;
    let depth = diesel::sql_query(
        "SELECT queue, task_name, priority, count(*) AS queued, \
                count(*) FILTER (WHERE due_at <= now()) AS due, \
                now() - min(due_at) FILTER (WHERE due_at <= now()) AS oldest_due_age \
         FROM queue_tasks WHERE status = 'queued' \
         GROUP BY queue, task_name, priority ORDER BY queue, task_name, priority DESC",
    )
    .get_results::<DepthRow>(conn)
    .await?;
    let o = diesel::sql_query(
        "SELECT count(*) AS unpublished, now() - min(o.created_at) AS oldest_age \
         FROM queue_outbox_pending p JOIN queue_outbox o ON o.id = p.outbox_id",
    )
    .get_result::<OutboxStatsRow>(conn)
    .await?;
    Ok(QueueStats {
        queued: c.queued,
        running: c.running,
        done: c.done,
        dead: c.dead,
        due: c.due,
        oldest_due_age: c.oldest_due_age.map(interval_to_duration),
        depth: depth
            .into_iter()
            .map(|r| QueueDepth {
                queue: r.queue,
                task_name: r.task_name,
                priority: r.priority,
                queued: r.queued,
                due: r.due,
                oldest_due_age: r.oldest_due_age.map(interval_to_duration),
            })
            .collect(),
        outbox_unpublished: o.unpublished,
        oldest_unpublished_age: o.oldest_age.map(interval_to_duration),
    })
}
