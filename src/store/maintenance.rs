use std::num::NonZeroU32;
use std::time::Duration;

use chrono::DateTime;
use chrono::Utc;
use diesel::sql_types;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

use crate::error::SchedulerError;
use crate::models::CleanupSummary;
use crate::models::ReapSummary;
use crate::models::Retention;
use crate::models::pg_interval;

// Reaper: expired leases go back to queued after the crash-retry delay, or to dead when no attempts
// remain, and each reaped task's open attempt closes. One statement, so both commit together.
// `expired` returns the locked, newest version of each row, so its lock_token is the lease being
// reaped. The attempt is closed by upsert, not UPDATE: a reclaim that committed after this
// statement's snapshot, but before the row lock, inserted an attempt the snapshot cannot see;
// ON CONFLICT still finds it. A running task always has its attempt (the claim inserts both at
// once), and a CHECK keeps `attempts >= 1` on every running row, so the `attempt_no =
// attempts` insert is always valid. It only repairs an imported row missing its attempt row,
// as `CANCEL` does.
// `statement_timestamp()` is stable within the statement, so the cutoff is an index bound on
// queue_tasks_expired_lease_idx, and it is never later than the `clock_timestamp()` an owner's
// own expiry check reads. A lease that expires during the statement waits for the next pass.
#[doc(hidden)]
pub const REAP: &str = r#"
    WITH expired AS (
        SELECT id, attempts, lock_token, locked_by FROM queue_tasks
        WHERE status = 'running' AND locked_until <= statement_timestamp()
        ORDER BY locked_until ASC, id ASC
        LIMIT $1
        FOR UPDATE SKIP LOCKED
    ), reaped AS (
        UPDATE queue_tasks AS q
        SET status = CASE WHEN q.attempts >= q.max_attempts THEN 'dead' ELSE 'queued' END,
            due_at = CASE WHEN q.attempts >= q.max_attempts THEN q.due_at
                          ELSE statement_timestamp() + $2::interval END,
            locked_by = NULL, locked_until = NULL,
            completed_at = CASE WHEN q.attempts >= q.max_attempts THEN statement_timestamp() ELSE NULL END,
            updated_at = statement_timestamp()
        FROM expired AS e WHERE q.id = e.id
        RETURNING q.id, q.status
    ), errors AS (
        INSERT INTO queue_task_errors (task_id, last_error)
        SELECT id, 'worker lease expired' FROM reaped
        ON CONFLICT (task_id) DO UPDATE SET last_error = excluded.last_error
    ), closed AS (
        INSERT INTO queue_task_attempts
            (task_id, attempt_no, lock_token, worker_id, finished_at, outcome, error)
        SELECT e.id, e.attempts, e.lock_token, e.locked_by, statement_timestamp(), 'lease_expired',
               'worker lease expired'
        FROM expired AS e JOIN reaped AS r ON r.id = e.id
        ON CONFLICT (task_id, lock_token) DO UPDATE
        SET finished_at = excluded.finished_at, outcome = excluded.outcome,
            error = excluded.error
        WHERE queue_task_attempts.finished_at IS NULL
    )
    SELECT status = 'dead' AS dead FROM reaped
"#;

// Retention cleanup, one statement per terminal status: each is an ordered range scan of
// queue_tasks_terminal_cleanup_idx with `completed_at < cutoff` as its index condition,
// stopping at the LIMIT. One OR across both statuses cannot be one range: the planner
// walks the whole index filtering every retained row, or bitmap-scans and sorts every
// eligible row before the LIMIT.
const CLEANUP_DONE: &str = r#"
    WITH doomed AS (
        SELECT id FROM queue_tasks
        WHERE status = 'done' AND completed_at < now() - $1::interval
        ORDER BY completed_at ASC, id ASC
        LIMIT $2
        FOR UPDATE SKIP LOCKED
    )
    DELETE FROM queue_tasks AS q USING doomed AS d WHERE q.id = d.id
"#;

const CLEANUP_DEAD: &str = r#"
    WITH doomed AS (
        SELECT id FROM queue_tasks
        WHERE status = 'dead' AND completed_at < now() - $1::interval
        ORDER BY completed_at ASC, id ASC
        LIMIT $2
        FOR UPDATE SKIP LOCKED
    )
    DELETE FROM queue_tasks AS q USING doomed AS d WHERE q.id = d.id
"#;

#[doc(hidden)]
pub const CLEANUP_CANCELLED: &str = r#"
    WITH doomed AS (
        SELECT id FROM queue_tasks
        WHERE status = 'cancelled' AND completed_at < now() - $1::interval
        ORDER BY completed_at ASC, id ASC
        LIMIT $2
        FOR UPDATE SKIP LOCKED
    )
    DELETE FROM queue_tasks AS q USING doomed AS d WHERE q.id = d.id
"#;

// Bound the index scan before filtering pending rows: otherwise a backlog of old pending
// commands makes every batch walk the whole relation before its LIMIT. A pending row can never
// appear for an existing outbox row, so the `NOT EXISTS` recheck before locking cannot become
// stale in the dangerous direction: a row without a pending row stays published. `OFFSET 0`
// keeps the recheck a per-row pkey probe instead of an anti join that would scan the whole
// pending relation. `locked` skips rows another relay or cleanup holds.
//
// Two forms: `CLEANUP_OUTBOX` starts at the oldest row, and `CLEANUP_OUTBOX_AFTER` resumes
// after a `(created_at, id)` cursor with an unconditional tuple comparison. A nullable
// `$3 IS NULL OR ...` predicate loses the tuple comparison from the generic plan's index
// condition, so the two forms stay separate.
#[doc(hidden)]
pub const CLEANUP_OUTBOX: &str = r#"
    WITH scanned AS (
        SELECT o.id, o.created_at
        FROM queue_outbox AS o
        WHERE o.created_at < now() - $1::interval
        ORDER BY o.created_at ASC, o.id ASC
        LIMIT $2
    ), doomed AS (
        SELECT s.id FROM scanned AS s
        WHERE NOT EXISTS (
            SELECT 1 FROM queue_outbox_pending AS p WHERE p.outbox_id = s.id OFFSET 0
        )
    ), locked AS (
        SELECT o.id
        FROM doomed AS d
        CROSS JOIN LATERAL (
            SELECT o.id FROM queue_outbox AS o
            WHERE o.id = d.id
            FOR UPDATE OF o SKIP LOCKED
        ) AS o
    ), deleted AS (
        DELETE FROM queue_outbox AS o
        WHERE o.id = ANY (ARRAY(SELECT l.id FROM locked AS l))
        RETURNING o.id
    )
    SELECT
        (SELECT count(*) FROM deleted) AS deleted,
        (SELECT count(*) FROM scanned) AS scanned,
        (SELECT s.created_at FROM scanned AS s ORDER BY s.created_at DESC, s.id DESC LIMIT 1)
            AS last_created_at,
        (SELECT s.id FROM scanned AS s ORDER BY s.created_at DESC, s.id DESC LIMIT 1)
            AS last_id
"#;

#[doc(hidden)]
pub const CLEANUP_OUTBOX_AFTER: &str = r#"
    WITH scanned AS (
        SELECT o.id, o.created_at
        FROM queue_outbox AS o
        WHERE o.created_at < now() - $1::interval
          AND (o.created_at, o.id) > ($3::timestamptz, $4::bigint)
        ORDER BY o.created_at ASC, o.id ASC
        LIMIT $2
    ), doomed AS (
        SELECT s.id FROM scanned AS s
        WHERE NOT EXISTS (
            SELECT 1 FROM queue_outbox_pending AS p WHERE p.outbox_id = s.id OFFSET 0
        )
    ), locked AS (
        SELECT o.id
        FROM doomed AS d
        CROSS JOIN LATERAL (
            SELECT o.id FROM queue_outbox AS o
            WHERE o.id = d.id
            FOR UPDATE OF o SKIP LOCKED
        ) AS o
    ), deleted AS (
        DELETE FROM queue_outbox AS o
        WHERE o.id = ANY (ARRAY(SELECT l.id FROM locked AS l))
        RETURNING o.id
    )
    SELECT
        (SELECT count(*) FROM deleted) AS deleted,
        (SELECT count(*) FROM scanned) AS scanned,
        (SELECT s.created_at FROM scanned AS s ORDER BY s.created_at DESC, s.id DESC LIMIT 1)
            AS last_created_at,
        (SELECT s.id FROM scanned AS s ORDER BY s.created_at DESC, s.id DESC LIMIT 1)
            AS last_id
"#;

#[derive(diesel::QueryableByName)]
struct ReapRow {
    #[diesel(sql_type = sql_types::Bool)]
    dead: bool,
}

/// Recover up to `batch` tasks whose lease expired: requeue after `crash_retry_delay`, or mark
/// dead when attempts are exhausted. Safe to run from several processes (SKIP LOCKED).
pub async fn reap_expired(
    conn: &mut AsyncPgConnection,
    batch: NonZeroU32,
    crash_retry_delay: Duration,
) -> Result<ReapSummary, SchedulerError> {
    let rows = diesel::sql_query(REAP)
        .bind::<sql_types::BigInt, _>(i64::from(batch.get()))
        .bind::<sql_types::Interval, _>(pg_interval(crash_retry_delay)?)
        .get_results::<ReapRow>(conn)
        .await?;
    let (mut requeued, mut dead) = (0, 0);
    for row in &rows {
        if row.dead {
            dead += 1;
        } else {
            requeued += 1;
        }
    }
    Ok(ReapSummary { requeued, dead })
}

#[derive(diesel::QueryableByName)]
struct OutboxRow {
    #[diesel(sql_type = sql_types::BigInt)]
    deleted: i64,
    #[diesel(sql_type = sql_types::BigInt)]
    scanned: i64,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Timestamptz>)]
    last_created_at: Option<DateTime<Utc>>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::BigInt>)]
    last_id: Option<i64>,
}

/// Cursor after the last outbox window scanned, `(created_at, id)`.
pub(crate) type OutboxCursor = Option<(DateTime<Utc>, i64)>;

/// What one bounded outbox window did.
pub(crate) struct OutboxWindow {
    /// Published rows deleted.
    pub deleted: usize,
    /// Rows scanned from `queue_outbox_created_idx`.
    pub scanned: usize,
    /// Cursor to resume from, or `None` when fewer rows than the window limit remained.
    pub next: OutboxCursor,
}

fn rows(n: i64) -> Result<usize, SchedulerError> {
    usize::try_from(n)
        .map_err(|_| SchedulerError::Invariant("cleanup deleted more rows than usize holds"))
}

/// Delete one bounded batch of expired terminal tasks per status (`done`, `dead` and
/// `cancelled`: at most `retention.batch_size` each). Retention over 5 years is rejected with
/// `Config` before any delete. The status batches commit separately when this does not run
/// inside a caller's transaction.
pub(crate) async fn cleanup_tasks(
    conn: &mut AsyncPgConnection,
    retention: &Retention,
) -> Result<CleanupSummary, SchedulerError> {
    retention.check()?;
    let batch = retention.batch_size;
    // Convert every interval first so invalid input is rejected before any delete.
    let done_age = pg_interval(retention.done)?;
    let dead_age = pg_interval(retention.dead)?;
    let done = diesel::sql_query(CLEANUP_DONE)
        .bind::<sql_types::Interval, _>(done_age)
        .bind::<sql_types::BigInt, _>(i64::from(batch.get()))
        .execute(conn)
        .await?;
    let dead = diesel::sql_query(CLEANUP_DEAD)
        .bind::<sql_types::Interval, _>(dead_age)
        .bind::<sql_types::BigInt, _>(i64::from(batch.get()))
        .execute(conn)
        .await?;
    let cancelled = diesel::sql_query(CLEANUP_CANCELLED)
        .bind::<sql_types::Interval, _>(dead_age)
        .bind::<sql_types::BigInt, _>(i64::from(batch.get()))
        .execute(conn)
        .await?;
    Ok(CleanupSummary {
        done,
        dead,
        cancelled,
        outbox: 0,
    })
}

/// Delete published outbox rows in one bounded window of at most `limit` rows, starting after
/// `cursor`. Returns the cursor for the next window, or `None` when fewer than `limit` rows
/// remained (the scan is exhausted).
pub(crate) async fn cleanup_outbox_window(
    conn: &mut AsyncPgConnection,
    retention: &Retention,
    cursor: OutboxCursor,
    limit: NonZeroU32,
) -> Result<OutboxWindow, SchedulerError> {
    let outbox_age = pg_interval(retention.outbox_published)?;
    let limit_rows = i64::from(limit.get());
    let row = match cursor {
        Some((created_at, id)) => {
            diesel::sql_query(CLEANUP_OUTBOX_AFTER)
                .bind::<sql_types::Interval, _>(outbox_age)
                .bind::<sql_types::BigInt, _>(limit_rows)
                .bind::<sql_types::Timestamptz, _>(created_at)
                .bind::<sql_types::BigInt, _>(id)
                .get_result::<OutboxRow>(conn)
                .await?
        }
        None => {
            diesel::sql_query(CLEANUP_OUTBOX)
                .bind::<sql_types::Interval, _>(outbox_age)
                .bind::<sql_types::BigInt, _>(limit_rows)
                .get_result::<OutboxRow>(conn)
                .await?
        }
    };
    let scanned = rows(row.scanned)?;
    let next = if scanned < usize::try_from(limit.get()).unwrap_or(usize::MAX) {
        None
    } else {
        match (row.last_created_at, row.last_id) {
            (Some(created_at), Some(id)) => Some((created_at, id)),
            _ => None,
        }
    };
    Ok(OutboxWindow {
        deleted: rows(row.deleted)?,
        scanned,
        next,
    })
}

/// Delete published outbox rows behind an old pending backlog. Each statement scans at most
/// `retention.batch_size` rows; later windows shrink to the remaining deletion budget. The
/// loop stops when `batch_size` published rows were deleted or a window scans fewer rows than
/// its limit (the eligible range is exhausted).
async fn cleanup_outbox(
    conn: &mut AsyncPgConnection,
    retention: &Retention,
    cursor: OutboxCursor,
) -> Result<usize, SchedulerError> {
    let batch = retention.batch_size;
    let mut cursor = cursor;
    let mut deleted = 0_u32;
    loop {
        let remaining = NonZeroU32::new(batch.get() - deleted).expect("deletion budget remains");
        let window = cleanup_outbox_window(conn, retention, cursor, remaining).await?;
        deleted += u32::try_from(window.deleted).map_err(|_| {
            SchedulerError::Invariant("an outbox window deleted more rows than u32 holds")
        })?;
        cursor = window.next;
        let window_size = usize::try_from(remaining.get()).unwrap_or(usize::MAX);
        if window.scanned < window_size || cursor.is_none() || deleted >= batch.get() {
            break;
        }
    }
    Ok(usize::try_from(deleted).unwrap_or(usize::MAX))
}

/// Delete expired terminal tasks per status (`done`, `dead` and `cancelled`: at most
/// `retention.batch_size` each) and published outbox rows (at most `retention.batch_size` for
/// this call). Retention over 5 years is rejected with `Config` before any delete. The batches
/// commit separately, so a database error mid-call leaves earlier batches committed.
///
/// The outbox loop walks bounded windows of `batch_size` rows at a time over
/// `queue_outbox_created_idx` until it deletes `batch_size` published rows or reaches the end of
/// the eligible range. An old pending backlog therefore cannot stall it, and no single
/// statement scans more than `batch_size` rows.
pub async fn cleanup(
    conn: &mut AsyncPgConnection,
    retention: &Retention,
) -> Result<CleanupSummary, SchedulerError> {
    let mut summary = cleanup_tasks(conn, retention).await?;
    summary.outbox = cleanup_outbox(conn, retention, None).await?;
    Ok(summary)
}
