//! Everything the health-first overview shows, in one call. Each statement is bounded by
//! `count_cap`, the number of queues or workers, or a rare state, however large the tables grow.
//! Verdicts (healthy, stalled, ...) are the caller's: this only gathers numbers.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::time::Duration;

use chrono::DateTime;
use chrono::Utc;
use diesel::pg::data_types::PgInterval;
use diesel::sql_types;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

use super::AdminAction;
use super::QueuePause;
use super::WorkerView;
use super::admin_actions;
use super::paused_queues;
use super::workers;
use crate::error::SchedulerError;
use crate::ids::QueueName;
use crate::ids::TaskName;
use crate::models::interval_to_duration;
use crate::models::pg_interval;

/// Bounds for [`overview`]. The defaults suit a page refreshed every few seconds.
#[derive(Debug, Clone)]
pub struct OverviewParams {
    /// How far back the done/dead/failure figures look.
    pub window: Duration,
    /// Rows any one count or window scan reads.
    pub count_cap: NonZeroU32,
    /// Oldest due rows per queue checked for names no worker handles.
    pub no_handler_probe: NonZeroU32,
    /// Most failure groups returned.
    pub failure_groups: NonZeroU32,
    /// Most recent admin actions returned.
    pub recent_actions: NonZeroU32,
}

impl OverviewParams {
    /// `count_cap` as the bound the queries bind and compare against.
    fn cap(&self) -> i64 {
        i64::from(self.count_cap.get())
    }
}

// `const` items, so a zero fails the build rather than panicking in `default()`.
const DEFAULT_COUNT_CAP: NonZeroU32 = NonZeroU32::new(10_000).unwrap();
const DEFAULT_NO_HANDLER_PROBE: NonZeroU32 = NonZeroU32::new(100).unwrap();
const DEFAULT_FAILURE_GROUPS: NonZeroU32 = NonZeroU32::new(20).unwrap();
const DEFAULT_RECENT_ACTIONS: NonZeroU32 = NonZeroU32::new(10).unwrap();

impl Default for OverviewParams {
    fn default() -> Self {
        Self {
            window: Duration::from_secs(3600),
            count_cap: DEFAULT_COUNT_CAP,
            no_handler_probe: DEFAULT_NO_HANDLER_PROBE,
            failure_groups: DEFAULT_FAILURE_GROUPS,
            recent_actions: DEFAULT_RECENT_ACTIONS,
        }
    }
}

/// A count that is exact unless `capped`, when it means "at least `value`".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Count {
    /// The count, or the cap it stopped at.
    pub value: i64,
    /// Whether counting stopped at the cap.
    pub capped: bool,
}

/// One queue's figures.
#[derive(Debug, Clone)]
pub struct QueueOverview {
    /// The queue.
    pub queue: QueueName,
    /// Tasks in `queued`, due or not.
    pub queued: Count,
    /// Queued tasks whose `due_at` has passed.
    pub due: Count,
    /// Age of the oldest due task; `None` if none is due.
    pub oldest_due_age: Option<Duration>,
    /// Tasks in `running`.
    pub running: i64,
    /// Done and dead within the window (see `Overview::done_covered`).
    pub done: Count,
    /// See `done`.
    pub dead: Count,
}

/// Recent failures of one task name with one error message.
#[derive(Debug, Clone)]
pub struct FailureGroup {
    /// The task name.
    pub task_name: TaskName,
    /// The error message; `None` if none was recorded, a different group from `Some("")`.
    pub error: Option<String>,
    /// Tasks that went `dead` with this error within the window. A capped zero means the scan
    /// was cut short before it found one.
    pub dead: Count,
    /// Attempts that failed with this error and were retried or lost their lease,
    /// within the window. A capped zero reads as for `dead`.
    pub failed_attempts: Count,
}

/// Due task names in `queue` that no worker serving it handles.
#[derive(Debug, Clone)]
pub struct NoHandler {
    /// The queue.
    pub queue: QueueName,
    /// The unhandled names.
    pub task_names: Vec<TaskName>,
}

/// Everything the admin overview shows, from one [`overview`] call.
#[derive(Debug, Clone)]
pub struct Overview {
    /// The database's `now()`.
    pub generated_at: DateTime<Utc>,
    /// The window asked for.
    pub window: Duration,
    /// How far back the done / dead counts really reach: `window`, or less when `count_cap`
    /// cut the scan short.
    pub done_covered: Duration,
    /// As `done_covered`, for dead counts.
    pub dead_covered: Duration,
    /// How far back the failure groups' failed-attempt counts reach: `window`, or less when
    /// the newest `count_cap` attempts started within a shorter span.
    pub attempts_covered: Duration,
    /// Each queue with queued or running tasks, a worker serving it, or a pause.
    pub queues: Vec<QueueOverview>,
    /// Registered workers, live ones first.
    pub workers: Vec<WorkerView>,
    /// Paused queues.
    pub paused: Vec<QueuePause>,
    /// The largest failure groups, most failures first.
    pub failure_groups: Vec<FailureGroup>,
    /// Queues whose oldest due tasks include names no worker serving them handles.
    pub no_handler: Vec<NoHandler>,
    /// The newest admin actions.
    pub recent_actions: Vec<AdminAction>,
}

// Skip-scan: each step jumps to the next distinct queue through a queued-row index that leads
// with `queue` (the planner picks queue_tasks_due_idx, the smaller of it and the claim index).
#[doc(hidden)]
pub const OVERVIEW_QUEUES: &str = "\
    WITH RECURSIVE q AS ( \
        (SELECT queue FROM queue_tasks WHERE status = 'queued' ORDER BY queue LIMIT 1) \
        UNION ALL \
        SELECT (SELECT t.queue FROM queue_tasks t WHERE t.status = 'queued' AND t.queue > q.queue \
                ORDER BY t.queue LIMIT 1) \
        FROM q WHERE q.queue IS NOT NULL) \
    SELECT queue FROM q WHERE queue IS NOT NULL";

// Binds: $1 queue names, $2 count_cap. The oldest due age uses the bare `min(due_at)` of
// `next_due_in` (queue_tasks_due_idx), NULL if the earliest queued task isn't due yet.
#[doc(hidden)]
pub const OVERVIEW_COUNTS: &str = "\
    SELECT u.queue, \
        (SELECT count(*) FROM (SELECT 1 FROM queue_tasks \
            WHERE status = 'queued' AND queue = u.queue LIMIT $2) s) AS queued, \
        (SELECT count(*) FROM (SELECT 1 FROM queue_tasks \
            WHERE status = 'queued' AND queue = u.queue AND due_at <= now() LIMIT $2) s) AS due, \
        CASE WHEN m.due_at <= now() THEN now() - m.due_at END AS oldest_due_age \
    FROM unnest($1::text[]) AS u(queue) \
    CROSS JOIN LATERAL (SELECT min(due_at) AS due_at FROM queue_tasks \
        WHERE status = 'queued' AND queue = u.queue) AS m";

#[doc(hidden)]
pub const OVERVIEW_RUNNING: &str =
    "SELECT queue, count(*) AS n FROM queue_tasks WHERE status = 'running' GROUP BY queue";

// Newest `count_cap` finished rows in the window, by queue. Binds: $1 window, $2 count_cap.
macro_rules! window_scan {
    ($status:literal) => {
        concat!(
            "SELECT queue, count(*) AS n, min(completed_at) AS oldest FROM (\
                SELECT queue, completed_at FROM queue_tasks \
                WHERE status = '",
            $status,
            "' AND completed_at > now() - $1 \
                ORDER BY completed_at DESC, id DESC LIMIT $2) s GROUP BY queue"
        )
    };
}
#[doc(hidden)]
pub const OVERVIEW_DONE: &str = window_scan!("done");
#[doc(hidden)]
pub const OVERVIEW_DEAD: &str = window_scan!("dead");

// Binds: $1 window, $2 count_cap. Grouped by the raw `last_error`: NULL and '' are two groups.
#[doc(hidden)]
pub const DEAD_GROUPS: &str = "\
    SELECT task_name, e.last_error AS error, count(*) AS n FROM (\
        SELECT id, task_name FROM queue_tasks \
        WHERE status = 'dead' AND completed_at > now() - $1 \
        ORDER BY completed_at DESC, id DESC LIMIT $2) t \
    LEFT JOIN queue_task_errors e ON e.task_id = t.id GROUP BY 1, 2";

// Binds: $1 window, $2 count_cap. The newest `count_cap` attempts started in the window,
// failed or not, through queue_task_attempts_started_idx (no index on outcome or finished_at:
// it would stop attempt closes from being HOT updates). The failed ones are grouped by the raw
// error, as `DEAD_GROUPS`. Every row carries the scan's size and oldest start, and one row with
// a NULL task_name comes back when nothing failed, so the covered span is known either way.
#[doc(hidden)]
pub const OVERVIEW_FAILED_ATTEMPTS: &str = "\
    WITH a AS (\
        SELECT task_id, outcome, error, started_at FROM queue_task_attempts \
        WHERE started_at >= now() - $1 ORDER BY started_at DESC LIMIT $2\
    ), g AS (\
        SELECT t.task_name, a.error, count(*) AS n \
        FROM a JOIN queue_tasks t ON t.id = a.task_id \
        WHERE a.outcome IN ('retry', 'lease_expired') GROUP BY 1, 2\
    ) \
    SELECT g.task_name, g.error, g.n, s.scanned, s.oldest \
    FROM (SELECT count(*) AS scanned, min(started_at) AS oldest FROM a) s \
    LEFT JOIN g ON true";

// Binds: $1 queue names, $2 probe size: the oldest due rows of each.
#[doc(hidden)]
pub const NO_HANDLER: &str = "\
    SELECT u.queue, s.task_name FROM unnest($1::text[]) AS u(queue) \
    CROSS JOIN LATERAL (SELECT DISTINCT task_name FROM (SELECT task_name FROM queue_tasks \
        WHERE status = 'queued' AND queue = u.queue AND due_at <= now() \
        ORDER BY due_at, id LIMIT $2) p) s";

#[derive(diesel::QueryableByName)]
struct NowRow {
    #[diesel(sql_type = sql_types::Timestamptz)]
    now: DateTime<Utc>,
}

#[derive(diesel::QueryableByName)]
struct QueueRow {
    #[diesel(sql_type = sql_types::Text)]
    queue: QueueName,
}

#[derive(diesel::QueryableByName)]
struct CountsRow {
    #[diesel(sql_type = sql_types::Text)]
    queue: QueueName,
    #[diesel(sql_type = sql_types::BigInt)]
    queued: i64,
    #[diesel(sql_type = sql_types::BigInt)]
    due: i64,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Interval>)]
    oldest_due_age: Option<PgInterval>,
}

#[derive(diesel::QueryableByName)]
struct RunningRow {
    #[diesel(sql_type = sql_types::Text)]
    queue: QueueName,
    #[diesel(sql_type = sql_types::BigInt)]
    n: i64,
}

#[derive(diesel::QueryableByName)]
struct WindowRow {
    #[diesel(sql_type = sql_types::Text)]
    queue: QueueName,
    #[diesel(sql_type = sql_types::BigInt)]
    n: i64,
    #[diesel(sql_type = sql_types::Timestamptz)]
    oldest: DateTime<Utc>,
}

#[derive(diesel::QueryableByName)]
struct GroupRow {
    #[diesel(sql_type = sql_types::Text)]
    task_name: TaskName,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    error: Option<String>,
    #[diesel(sql_type = sql_types::BigInt)]
    n: i64,
}

#[derive(diesel::QueryableByName)]
struct AttemptGroupRow {
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    task_name: Option<TaskName>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    error: Option<String>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::BigInt>)]
    n: Option<i64>,
    #[diesel(sql_type = sql_types::BigInt)]
    scanned: i64,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Timestamptz>)]
    oldest: Option<DateTime<Utc>>,
}

#[derive(diesel::QueryableByName)]
struct NameRow {
    #[diesel(sql_type = sql_types::Text)]
    queue: QueueName,
    #[diesel(sql_type = sql_types::Text)]
    task_name: TaskName,
}

fn names(queues: &BTreeSet<String>) -> Vec<&str> {
    queues.iter().map(String::as_str).collect()
}

/// Finished rows per queue plus how far back the scan really reached.
struct Window {
    per_queue: HashMap<QueueName, i64>,
    capped: bool,
    covered: Duration,
}

/// The span a window scan reached: `window`, unless it was cut short by the cap.
fn covered(
    p: &OverviewParams,
    now: DateTime<Utc>,
    capped: bool,
    oldest: Option<DateTime<Utc>>,
) -> Duration {
    match oldest {
        Some(oldest) if capped => (now - oldest).to_std().unwrap_or_default().min(p.window),
        _ => p.window,
    }
}

async fn window_counts(
    conn: &mut AsyncPgConnection,
    sql: &str,
    p: &OverviewParams,
    now: DateTime<Utc>,
) -> Result<Window, SchedulerError> {
    let rows = diesel::sql_query(sql)
        .bind::<sql_types::Interval, _>(pg_interval(p.window)?)
        .bind::<sql_types::BigInt, _>(p.cap())
        .get_results::<WindowRow>(conn)
        .await?;
    let capped = rows.iter().map(|r| r.n).sum::<i64>() >= p.cap();
    let covered = covered(p, now, capped, rows.iter().map(|r| r.oldest).min());
    Ok(Window {
        per_queue: rows.into_iter().map(|r| (r.queue, r.n)).collect(),
        capped,
        covered,
    })
}

/// Dead tasks and failed attempts by `(task_name, error)`, worst first, and the span the
/// failed-attempt counts cover.
async fn failure_groups(
    conn: &mut AsyncPgConnection,
    p: &OverviewParams,
    now: DateTime<Utc>,
) -> Result<(Vec<FailureGroup>, Duration), SchedulerError> {
    let dead = diesel::sql_query(DEAD_GROUPS)
        .bind::<sql_types::Interval, _>(pg_interval(p.window)?)
        .bind::<sql_types::BigInt, _>(p.cap())
        .get_results::<GroupRow>(conn)
        .await?;
    let dead_capped = dead.iter().map(|r| r.n).sum::<i64>() >= p.cap();
    let attempts = diesel::sql_query(OVERVIEW_FAILED_ATTEMPTS)
        .bind::<sql_types::Interval, _>(pg_interval(p.window)?)
        .bind::<sql_types::BigInt, _>(p.cap())
        .get_results::<AttemptGroupRow>(conn)
        .await?;
    // Every row repeats the scan's size and oldest start; there is always at least one.
    let (scanned, oldest) = match attempts.as_slice() {
        [r, ..] => (r.scanned, r.oldest),
        [] => (0, None),
    };
    let attempts_capped = scanned >= p.cap();
    let attempts_covered = covered(p, now, attempts_capped, oldest);
    let attempts = attempts.into_iter().filter_map(|r| {
        Some(GroupRow {
            task_name: r.task_name?,
            error: r.error,
            n: r.n?,
        })
    });

    let mut merged: HashMap<(TaskName, Option<String>), FailureGroup> = HashMap::new();
    let tagged = dead
        .into_iter()
        .map(|r| (r, true))
        .chain(attempts.map(|r| (r, false)));
    for (r, dead) in tagged {
        // A count its scan never reached is zero only as far as that scan went.
        let zero = |capped| Count { value: 0, capped };
        let g = merged
            .entry((r.task_name.clone(), r.error.clone()))
            .or_insert(FailureGroup {
                task_name: r.task_name,
                error: r.error,
                dead: zero(dead_capped),
                failed_attempts: zero(attempts_capped),
            });
        let count = if dead {
            &mut g.dead
        } else {
            &mut g.failed_attempts
        };
        count.value = r.n;
    }
    let mut groups: Vec<_> = merged.into_values().collect();
    groups.sort_by(|a, b| {
        let total = |g: &FailureGroup| g.dead.value + g.failed_attempts.value;
        total(b)
            .cmp(&total(a))
            .then_with(|| a.task_name.as_str().cmp(b.task_name.as_str()))
            .then_with(|| a.error.cmp(&b.error))
    });
    let keep = usize::try_from(p.failure_groups.get())
        .map_err(|_| SchedulerError::Invariant("failure group limit does not fit in usize"))?;
    groups.truncate(keep);
    Ok((groups, attempts_covered))
}

/// Due names no serving worker of the queue lists. Queues nobody serves are skipped: the health
/// rule reports those.
async fn no_handler(
    conn: &mut AsyncPgConnection,
    p: &OverviewParams,
    due_queues: &BTreeSet<String>,
    workers: &[WorkerView],
) -> Result<Vec<NoHandler>, SchedulerError> {
    let served: BTreeSet<String> = due_queues
        .iter()
        .filter(|q| {
            workers
                .iter()
                .any(|w| w.serves() && w.queues.iter().any(|wq| wq.name.as_str() == q.as_str()))
        })
        .cloned()
        .collect();
    if served.is_empty() {
        return Ok(Vec::new());
    }
    let rows = diesel::sql_query(NO_HANDLER)
        .bind::<sql_types::Array<sql_types::Text>, _>(names(&served))
        .bind::<sql_types::BigInt, _>(i64::from(p.no_handler_probe.get()))
        .get_results::<NameRow>(conn)
        .await?;
    let mut out: Vec<NoHandler> = Vec::new();
    for queue in &served {
        let handled: BTreeSet<&str> = workers
            .iter()
            .filter(|w| w.serves() && w.queues.iter().any(|wq| wq.name.as_str() == queue))
            .flat_map(|w| w.task_names.iter().map(TaskName::as_str))
            .collect();
        let mut task_names: Vec<TaskName> = rows
            .iter()
            .filter(|r| r.queue.as_str() == queue && !handled.contains(r.task_name.as_str()))
            .map(|r| r.task_name.clone())
            .collect();
        task_names.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        if !task_names.is_empty() {
            let queue = QueueName::try_from(queue.as_str())
                .map_err(|_| SchedulerError::Invariant("invalid queue name"))?;
            out.push(NoHandler { queue, task_names });
        }
    }
    Ok(out)
}

/// Gathers the [`Overview`]. Every statement is bounded by `p`, the number of queues or
/// the number of workers, so it stays cheap on large tables.
pub async fn overview(
    conn: &mut AsyncPgConnection,
    p: &OverviewParams,
) -> Result<Overview, SchedulerError> {
    let generated_at = diesel::sql_query("SELECT now() AS now")
        .get_result::<NowRow>(conn)
        .await?
        .now;
    let workers = workers(conn).await?;
    let paused = paused_queues(conn).await?;

    // Queue set: queued rows (skip-scan), running rows, serving workers, paused queues.
    let mut set = BTreeSet::new();
    let queued = diesel::sql_query(OVERVIEW_QUEUES)
        .get_results::<QueueRow>(conn)
        .await?;
    let running = diesel::sql_query(OVERVIEW_RUNNING)
        .get_results::<RunningRow>(conn)
        .await?;
    set.extend(queued.into_iter().map(|r| r.queue.as_str().to_owned()));
    set.extend(running.iter().map(|r| r.queue.as_str().to_owned()));
    for w in workers.iter().filter(|w| w.serves()) {
        set.extend(w.queues.iter().map(|q| q.name.as_str().to_owned()));
    }
    set.extend(paused.iter().map(|q| q.queue.as_str().to_owned()));

    let counts = diesel::sql_query(OVERVIEW_COUNTS)
        .bind::<sql_types::Array<sql_types::Text>, _>(names(&set))
        .bind::<sql_types::BigInt, _>(p.cap())
        .get_results::<CountsRow>(conn)
        .await?;
    let done = window_counts(conn, OVERVIEW_DONE, p, generated_at).await?;
    let dead = window_counts(conn, OVERVIEW_DEAD, p, generated_at).await?;

    let cap = |value: i64| Count {
        value,
        capped: value >= p.cap(),
    };
    let windowed = |w: &Window, q: &QueueName| Count {
        value: w.per_queue.get(q).copied().unwrap_or(0),
        capped: w.capped,
    };
    let running: HashMap<_, _> = running.into_iter().map(|r| (r.queue, r.n)).collect();
    let due_queues = counts
        .iter()
        .filter(|r| r.due > 0)
        .map(|r| r.queue.as_str().to_owned());
    let due_queues: BTreeSet<String> = due_queues.collect();
    let queues = counts
        .into_iter()
        .map(|r| QueueOverview {
            queued: cap(r.queued),
            due: cap(r.due),
            oldest_due_age: r.oldest_due_age.map(interval_to_duration),
            running: running.get(&r.queue).copied().unwrap_or(0),
            done: windowed(&done, &r.queue),
            dead: windowed(&dead, &r.queue),
            queue: r.queue,
        })
        .collect();

    let (failure_groups, attempts_covered) = failure_groups(conn, p, generated_at).await?;
    Ok(Overview {
        generated_at,
        window: p.window,
        done_covered: done.covered,
        dead_covered: dead.covered,
        attempts_covered,
        queues,
        failure_groups,
        no_handler: no_handler(conn, p, &due_queues, &workers).await?,
        recent_actions: admin_actions(conn, None, p.recent_actions, p.count_cap).await?,
        workers,
        paused,
    })
}
