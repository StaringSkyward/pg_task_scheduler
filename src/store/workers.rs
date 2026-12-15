//! The display-only worker registry (`queue_workers`). Claims and ownership never read it.

use std::time::Duration;

use chrono::DateTime;
use chrono::Utc;
use diesel::pg::data_types::PgInterval;
use diesel::sql_types;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

use crate::error::SchedulerError;
use crate::ids::QueueName;
use crate::ids::TaskName;
use crate::ids::WorkerId;
use crate::models::ParseEnumError;
use crate::models::pg_interval;
use crate::models::text_enum;

/// A registered worker's state, from its health.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerStatus {
    /// Running; not every health input has reported yet
    /// ([`HealthStatus::Starting`](crate::HealthStatus::Starting)).
    Starting,
    /// Its health is [`Healthy`](crate::HealthStatus::Healthy).
    Healthy,
    /// Its health is [`Degraded`](crate::HealthStatus::Degraded).
    Degraded,
    /// Shutting down; it claims nothing more, so it serves no queue.
    Stopping,
}

text_enum!(WorkerStatus, "worker status", {
    Starting => "starting", Healthy => "healthy", Degraded => "degraded", Stopping => "stopping",
});

/// One served queue as a worker reports it.
#[derive(Debug, Clone)]
pub struct QueueSlots {
    /// The queue.
    pub name: QueueName,
    /// Most handlers the worker runs at once for it.
    pub limit: usize,
    /// Handlers running now.
    pub in_use: usize,
    /// Time since one of this worker's dispatches for the queue last ended, measured locally.
    pub finished_ago: Option<Duration>,
}

/// What a worker writes to its registry row.
#[derive(Debug, Clone)]
pub struct WorkerRegistration {
    /// The worker's id.
    pub worker_id: WorkerId,
    /// Display name; the worker id is shown when `None`.
    pub label: Option<String>,
    /// Its state.
    pub status: WorkerStatus,
    /// Its latest health error.
    pub last_error: Option<String>,
    /// The queues it serves.
    pub queues: Vec<QueueSlots>,
    /// The task names it has handlers for.
    pub task_names: Vec<TaskName>,
    /// The row reads as lost once this long passes without another write.
    pub lost_after: Duration,
}

const UPSERT_WORKER: &str = r#"
    WITH worker AS (
        INSERT INTO queue_workers (worker_id, lost_after)
        VALUES ($1, statement_timestamp() + $2)
        ON CONFLICT (worker_id) DO UPDATE
        SET last_seen_at = statement_timestamp(), lost_after = excluded.lost_after
        RETURNING worker_id
    )
    INSERT INTO queue_worker_statuses (worker_id, status)
    SELECT worker_id, $3 FROM worker
    ON CONFLICT (worker_id) DO UPDATE SET status = excluded.status
"#;

const SYNC_LABEL: &str = r#"
    WITH removed AS (
        DELETE FROM queue_worker_labels WHERE worker_id = $1 AND $2 IS NULL
    )
    INSERT INTO queue_worker_labels (worker_id, label)
    SELECT $1, $2 WHERE $2 IS NOT NULL
    ON CONFLICT (worker_id) DO UPDATE SET label = excluded.label
"#;

const SYNC_ERROR: &str = r#"
    WITH removed AS (
        DELETE FROM queue_worker_errors WHERE worker_id = $1 AND $2 IS NULL
    )
    INSERT INTO queue_worker_errors (worker_id, last_error)
    SELECT $1, $2 WHERE $2 IS NOT NULL
    ON CONFLICT (worker_id) DO UPDATE SET last_error = excluded.last_error
"#;

const DROP_QUEUES: &str =
    "DELETE FROM queue_worker_queues WHERE worker_id = $1 AND queue <> ALL($2)";

// Binds: $1 worker_id, $2..$4 the queues' names, limits and in_use.
const UPSERT_QUEUES: &str = r#"
    INSERT INTO queue_worker_queues (worker_id, queue, slot_limit, in_use)
    SELECT $1, name, lim, in_use
    FROM unnest($2::text[], $3::bigint[], $4::bigint[]) AS q (name, lim, in_use)
    ON CONFLICT (worker_id, queue) DO UPDATE
    SET slot_limit = excluded.slot_limit, in_use = excluded.in_use
"#;

// Times are PostgreSQL's, so host clock skew doesn't matter. A reported finish replaces its row;
// any finish not reported this time is removed.
const SYNC_FINISHES: &str = r#"
    WITH input AS (
        SELECT name, statement_timestamp() - ago AS last_finished_at
        FROM unnest($2::text[], $3::interval[]) AS q (name, ago)
    ), removed AS (
        DELETE FROM queue_worker_queue_finishes f
        WHERE f.worker_id = $1 AND NOT EXISTS (
            SELECT 1 FROM input i
            WHERE i.name = f.queue AND i.last_finished_at IS NOT NULL
        )
    )
    INSERT INTO queue_worker_queue_finishes (worker_id, queue, last_finished_at)
    SELECT $1, name, last_finished_at FROM input WHERE last_finished_at IS NOT NULL
    ON CONFLICT (worker_id, queue) DO UPDATE
    SET last_finished_at = excluded.last_finished_at
"#;

const DROP_TASK_NAMES: &str =
    "DELETE FROM queue_worker_task_names WHERE worker_id = $1 AND task_name <> ALL($2)";

const INSERT_TASK_NAMES: &str = "INSERT INTO queue_worker_task_names (worker_id, task_name) \
     SELECT $1, unnest($2::text[]) ON CONFLICT DO NOTHING";

fn big(n: usize) -> Result<i64, SchedulerError> {
    i64::try_from(n).map_err(|_| SchedulerError::Invariant("queue slot count exceeds i64::MAX"))
}

/// Insert or refresh this worker's row, its queue rows and its task-name rows, in one
/// transaction; queues and names it no longer reports are deleted.
pub async fn upsert_worker(
    conn: &mut AsyncPgConnection,
    reg: &WorkerRegistration,
) -> Result<(), SchedulerError> {
    let q = &reg.queues;
    let queue_names: Vec<&str> = q.iter().map(|s| s.name.as_str()).collect();
    let task_names: Vec<&str> = reg.task_names.iter().map(TaskName::as_str).collect();
    let lost_after = pg_interval(reg.lost_after)?;
    let limits = q
        .iter()
        .map(|s| big(s.limit))
        .collect::<Result<Vec<_>, _>>()?;
    let in_use = q
        .iter()
        .map(|s| big(s.in_use))
        .collect::<Result<Vec<_>, _>>()?;
    let finished_ago = q
        .iter()
        .map(|s| s.finished_ago.map(pg_interval).transpose())
        .collect::<Result<Vec<Option<PgInterval>>, _>>()?;
    conn.transaction::<(), SchedulerError, _>(async |conn| {
        diesel::sql_query(UPSERT_WORKER)
            .bind::<sql_types::Text, _>(&reg.worker_id)
            .bind::<sql_types::Interval, _>(lost_after)
            .bind::<sql_types::Text, _>(reg.status.as_str())
            .execute(conn)
            .await?;
        diesel::sql_query(SYNC_LABEL)
            .bind::<sql_types::Text, _>(&reg.worker_id)
            .bind::<sql_types::Nullable<sql_types::Text>, _>(&reg.label)
            .execute(conn)
            .await?;
        diesel::sql_query(SYNC_ERROR)
            .bind::<sql_types::Text, _>(&reg.worker_id)
            .bind::<sql_types::Nullable<sql_types::Text>, _>(&reg.last_error)
            .execute(conn)
            .await?;
        diesel::sql_query(DROP_QUEUES)
            .bind::<sql_types::Text, _>(&reg.worker_id)
            .bind::<sql_types::Array<sql_types::Text>, _>(&queue_names)
            .execute(conn)
            .await?;
        diesel::sql_query(UPSERT_QUEUES)
            .bind::<sql_types::Text, _>(&reg.worker_id)
            .bind::<sql_types::Array<sql_types::Text>, _>(&queue_names)
            .bind::<sql_types::Array<sql_types::BigInt>, _>(&limits)
            .bind::<sql_types::Array<sql_types::BigInt>, _>(&in_use)
            .execute(conn)
            .await?;
        diesel::sql_query(SYNC_FINISHES)
            .bind::<sql_types::Text, _>(&reg.worker_id)
            .bind::<sql_types::Array<sql_types::Text>, _>(&queue_names)
            .bind::<sql_types::Array<sql_types::Nullable<sql_types::Interval>>, _>(&finished_ago)
            .execute(conn)
            .await?;
        diesel::sql_query(DROP_TASK_NAMES)
            .bind::<sql_types::Text, _>(&reg.worker_id)
            .bind::<sql_types::Array<sql_types::Text>, _>(&task_names)
            .execute(conn)
            .await?;
        diesel::sql_query(INSERT_TASK_NAMES)
            .bind::<sql_types::Text, _>(&reg.worker_id)
            .bind::<sql_types::Array<sql_types::Text>, _>(&task_names)
            .execute(conn)
            .await?;
        Ok(())
    })
    .await
}

/// Delete a worker's row (a clean shutdown).
pub async fn remove_worker(
    conn: &mut AsyncPgConnection,
    id: &WorkerId,
) -> Result<(), SchedulerError> {
    diesel::sql_query("DELETE FROM queue_workers WHERE worker_id = $1")
        .bind::<sql_types::Text, _>(id)
        .execute(conn)
        .await?;
    Ok(())
}

/// Delete rows not written for 24 h; returns how many.
pub async fn prune_workers(conn: &mut AsyncPgConnection) -> Result<usize, SchedulerError> {
    Ok(diesel::sql_query(
        "DELETE FROM queue_workers WHERE last_seen_at < now() - interval '24 hours'",
    )
    .execute(conn)
    .await?)
}

/// One queue a worker serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerQueueView {
    /// The queue.
    pub name: QueueName,
    /// Most handlers the worker runs at once for it.
    pub limit: i64,
    /// Handlers running at the last write.
    pub in_use: i64,
    /// Whether the queue is paused now (read from `queue_pauses` when listed).
    pub paused: bool,
    /// When one of the worker's dispatches for the queue last ended.
    pub last_finished_at: Option<DateTime<Utc>>,
}

/// A queue as the workers query renders it. The finish time travels as epoch microseconds
/// because PostgreSQL's text form of a BC timestamp does not decode as an RFC 3339 string.
#[derive(serde::Deserialize)]
struct RawQueue {
    name: QueueName,
    limit: i64,
    in_use: i64,
    paused: bool,
    last_finished_us: Option<i64>,
}

impl TryFrom<RawQueue> for WorkerQueueView {
    type Error = SchedulerError;

    fn try_from(r: RawQueue) -> Result<Self, SchedulerError> {
        Ok(Self {
            name: r.name,
            limit: r.limit,
            in_use: r.in_use,
            paused: r.paused,
            last_finished_at: r
                .last_finished_us
                .map(|us| {
                    DateTime::from_timestamp_micros(us)
                        .ok_or(SchedulerError::Invariant("worker finish time out of range"))
                })
                .transpose()?,
        })
    }
}

/// A `queue_workers` row.
#[derive(Debug, Clone)]
pub struct WorkerView {
    /// The worker's id.
    pub worker_id: WorkerId,
    /// Display name; show the worker id when `None`.
    pub label: Option<String>,
    /// When the row was first written.
    pub started_at: DateTime<Utc>,
    /// When the row was last written.
    pub last_seen_at: DateTime<Utc>,
    /// The worker's state at the last write.
    pub status: WorkerStatus,
    /// Its latest health error at the last write.
    pub last_error: Option<String>,
    /// The queues it serves.
    pub queues: Vec<WorkerQueueView>,
    /// The task names it has handlers for.
    pub task_names: Vec<TaskName>,
    /// Not written within 3 × its `registry_interval`: it never counts as serving a queue.
    pub lost: bool,
}

impl WorkerView {
    /// Whether it counts as serving its queues: neither lost nor stopping.
    pub fn serves(&self) -> bool {
        !self.lost && self.status != WorkerStatus::Stopping
    }
}

#[derive(diesel::QueryableByName)]
struct WorkerRow {
    #[diesel(sql_type = sql_types::Text)]
    worker_id: WorkerId,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    label: Option<String>,
    #[diesel(sql_type = sql_types::Timestamptz)]
    started_at: DateTime<Utc>,
    #[diesel(sql_type = sql_types::Timestamptz)]
    last_seen_at: DateTime<Utc>,
    #[diesel(sql_type = sql_types::Text)]
    status: String,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    last_error: Option<String>,
    #[diesel(sql_type = sql_types::Bool)]
    lost: bool,
    #[diesel(sql_type = sql_types::Json)]
    queues: serde_json::Value,
    #[diesel(sql_type = sql_types::Array<sql_types::Text>)]
    task_names: Vec<TaskName>,
}

/// Every registered worker: live ones first, then by label (or id when unlabelled). Each
/// worker's queues are ordered by queue name; `paused` is read live.
///
/// One statement, so one snapshot whatever the caller's transaction and isolation.
pub async fn workers(conn: &mut AsyncPgConnection) -> Result<Vec<WorkerView>, SchedulerError> {
    let rows = diesel::sql_query(
        "SELECT w.worker_id, l.label, w.started_at, w.last_seen_at, s.status, e.last_error, \
                w.lost_after < now() AS lost, \
                coalesce((SELECT json_agg(json_build_object('name', q.queue, \
                        'limit', q.slot_limit, 'in_use', q.in_use, \
                        'paused', EXISTS (SELECT 1 FROM queue_pauses p WHERE p.queue = q.queue), \
                        'last_finished_us', \
                        (extract(epoch FROM f.last_finished_at) * 1000000)::bigint) ORDER BY q.queue) \
                    FROM queue_worker_queues q \
                    LEFT JOIN queue_worker_queue_finishes f \
                        ON f.worker_id = q.worker_id AND f.queue = q.queue \
                    WHERE q.worker_id = w.worker_id), '[]') AS queues, \
                coalesce((SELECT array_agg(t.task_name ORDER BY t.task_name) \
                    FROM queue_worker_task_names t WHERE t.worker_id = w.worker_id), '{}') \
                    AS task_names \
         FROM queue_workers w \
         JOIN queue_worker_statuses s ON s.worker_id = w.worker_id \
         LEFT JOIN queue_worker_labels l ON l.worker_id = w.worker_id \
         LEFT JOIN queue_worker_errors e ON e.worker_id = w.worker_id \
         ORDER BY lost, coalesce(l.label, w.worker_id), w.worker_id",
    )
    .get_results::<WorkerRow>(conn)
    .await?;
    rows.into_iter()
        .map(|r| {
            Ok(WorkerView {
                queues: serde_json::from_value::<Vec<RawQueue>>(r.queues)
                    .map_err(|_| SchedulerError::Invariant("malformed worker queue json"))?
                    .into_iter()
                    .map(WorkerQueueView::try_from)
                    .collect::<Result<_, _>>()?,
                task_names: r.task_names,
                worker_id: r.worker_id,
                label: r.label,
                started_at: r.started_at,
                last_seen_at: r.last_seen_at,
                status: r.status.parse().map_err(|_: ParseEnumError| {
                    SchedulerError::Invariant("unknown worker status")
                })?,
                last_error: r.last_error,
                lost: r.lost,
            })
        })
        .collect()
}
