use std::time::Duration;

use chrono::DateTime;
use chrono::Utc;
use diesel::OptionalExtension;
use diesel::pg::data_types::PgInterval;
use diesel::sql_types;
use diesel_async::AnsiTransactionManager;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::TransactionManager;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::error::SchedulerError;
use crate::ids::LockToken;
use crate::ids::TaskId;
use crate::ids::WorkerId;
use crate::models::AttemptClose;
use crate::models::AttemptOutcome;
use crate::models::FailureOutcome;
use crate::models::LeaseDuration;
use crate::models::OutboxCommand;
use crate::models::RetryOutcome;
use crate::models::TaskLease;
use crate::models::TaskStatus;
use crate::models::pg_interval;
use crate::store::bounds::set_timeouts;

// Ownership guard shared by every worker-owned mutation. Binds: $1 task id, $2 worker, $3 token,
// $4 installation id.
//
// Every transition first locks the row in its own statement (`lock_task_row`), then runs the
// guarded statement. PostgreSQL re-evaluates a statement's WHERE after a lock wait only when the
// blocker updated the row; a blocker that merely locked it and rolled back leaves the scan's
// earlier `clock_timestamp()` check stale. A new statement evaluates the expiry after the wait.
// The lock statement matches on ownership identity (id, worker, token) so a stale or fenced
// worker gets zero rows at once rather than waiting on, or deadlocking with, the current
// owner; expiry stays in the second statement because it must be read after the wait.
macro_rules! owned {
    () => {
        "WHERE id = $1 AND status = 'running' AND locked_by = $2 AND lock_token = $3 \
         AND EXISTS (SELECT 1 FROM queue_installation WHERE id = $4) \
         AND locked_until > clock_timestamp()"
    };
}

const LOCK_ROW: &str = "SELECT id FROM queue_tasks \
    WHERE id = $1 AND locked_by = $2 AND lock_token = $3 \
      AND EXISTS (SELECT 1 FROM queue_installation WHERE id = $4) FOR UPDATE";

const HEARTBEAT: &str = concat!(
    "UPDATE queue_tasks SET locked_until = clock_timestamp() + $5::interval, updated_at = statement_timestamp() ",
    owned!(),
    " RETURNING locked_until"
);

// Bounds the rest of the caller's transaction by the lease left, transaction-locally, before a
// transition locks anything: a call dropped while it waits or idles has its session ended by
// the server within the lease left after its last statement, which releases its row locks.
// Whole milliseconds, rounded up, in `1..=i32::MAX` (0 would mean no timeout). Keeps a
// non-zero host setting that is stricter (the `SET_TIMEOUTS` pattern, in `bounds`). Reads without a lock.
// Only a live lease under this token matches. No row sets nothing, and `bound` reports
// `LostOwnership` at once: an expired lease's 1 ms idle bound would end the session before its
// next statement arrived. Binds: $1 task id, $2 lock token, $3 installation id.
const BOUND: &str = "SELECT set_config(name, \
         CASE WHEN current_setting(name)::interval > interval '0' \
                   AND current_setting(name)::interval < b.ms::interval \
              THEN current_setting(name) ELSE b.ms END, true) \
     FROM (SELECT least(greatest(ceil(extract(epoch FROM locked_until - clock_timestamp()) * 1000), 1), \
                        2147483647)::bigint::text || 'ms' AS ms \
           FROM queue_tasks WHERE id = $1 AND lock_token = $2 \
             AND EXISTS (SELECT 1 FROM queue_installation WHERE id = $3) \
             AND locked_until > clock_timestamp()) b, \
          unnest(ARRAY['lock_timeout', 'statement_timeout', 'idle_in_transaction_session_timeout']) AS name";

const LOCK_OWNED: &str = concat!("SELECT id FROM queue_tasks ", owned!(), " FOR UPDATE");

const RELEASE: &str = concat!(
    "UPDATE queue_tasks SET status = 'queued', attempts = attempts - 1, \
     locked_by = NULL, locked_until = NULL, updated_at = statement_timestamp() ",
    owned!(),
    " RETURNING statement_timestamp() AS at"
);

const COMPLETE: &str = concat!(
    "UPDATE queue_tasks SET status = 'done', locked_by = NULL, locked_until = NULL, \
     completed_at = statement_timestamp(), updated_at = statement_timestamp() ",
    owned!(),
    " RETURNING statement_timestamp() AS at"
);

const COMPLETE_WITH_OUTBOX: &str = concat!(
    "WITH completed AS (
        UPDATE queue_tasks SET status = 'done', locked_by = NULL, locked_until = NULL,
            completed_at = statement_timestamp(), updated_at = statement_timestamp() ",
    owned!(),
    " RETURNING id, statement_timestamp() AS at
    ), outbox_insert AS (
        INSERT INTO queue_outbox (task_id, command_key)
        SELECT id, $5 FROM completed
        ON CONFLICT (command_key) DO NOTHING
        RETURNING id
    ), topic AS (
        INSERT INTO queue_outbox_topics (outbox_id, topic) SELECT id, $6 FROM outbox_insert
    ), payload AS (
        INSERT INTO queue_outbox_payloads (outbox_id, payload) SELECT id, $7 FROM outbox_insert
    ), pend AS (
        INSERT INTO queue_outbox_pending (outbox_id) SELECT id FROM outbox_insert
    )
    SELECT completed.at, EXISTS (SELECT 1 FROM outbox_insert) AS inserted
    FROM completed"
);

const RETRY: &str = concat!(
    "WITH retried AS (
        UPDATE queue_tasks SET
            status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
            due_at = CASE WHEN attempts >= max_attempts THEN due_at ELSE statement_timestamp() + $5::interval END,
            locked_by = NULL, locked_until = NULL,
            completed_at = CASE WHEN attempts >= max_attempts THEN statement_timestamp() ELSE NULL END,
            updated_at = statement_timestamp() ",
    owned!(),
    " RETURNING id, status, due_at, statement_timestamp() AS at
    ), errors AS (
        INSERT INTO queue_task_errors (task_id, last_error)
        SELECT id, $6 FROM retried
        ON CONFLICT (task_id) DO UPDATE SET last_error = excluded.last_error
    )
    SELECT status = 'dead' AS dead, due_at, at FROM retried"
);

const FAIL: &str = concat!(
    "WITH failed AS (
        UPDATE queue_tasks SET status = 'dead', locked_by = NULL, locked_until = NULL,
            completed_at = statement_timestamp(), updated_at = statement_timestamp() ",
    owned!(),
    " RETURNING id, statement_timestamp() AS at
    ), errors AS (
        INSERT INTO queue_task_errors (task_id, last_error)
        SELECT id, $5 FROM failed
        ON CONFLICT (task_id) DO UPDATE SET last_error = excluded.last_error
    )
    SELECT at FROM failed"
);

// Keyed by (task_id, lock_token): lock_token never repeats for a task, attempt_no can.
const CLOSE_ATTEMPT: &str = "UPDATE queue_task_attempts \
    SET finished_at = $5, outcome = $3, error = $4 \
    WHERE task_id = $1 AND lock_token = $2 AND finished_at IS NULL";

const COMPLETED_BY: &str = "SELECT EXISTS (SELECT 1 FROM queue_tasks \
    WHERE id = $1 AND status = 'done' AND lock_token = $2 \
      AND EXISTS (SELECT 1 FROM queue_installation WHERE id = $3)) AS done";

const LEASE_STATUS: &str = "SELECT status FROM queue_tasks WHERE id = $1 AND lock_token = $2 \
    AND EXISTS (SELECT 1 FROM queue_installation WHERE id = $3)";

#[derive(diesel::QueryableByName)]
struct StatusRow {
    #[diesel(sql_type = sql_types::Text)]
    status: String,
}

#[derive(diesel::QueryableByName)]
struct IdRow {
    #[diesel(sql_type = sql_types::BigInt)]
    #[allow(dead_code)]
    id: i64,
}

#[derive(diesel::QueryableByName)]
struct AtRow {
    #[diesel(sql_type = sql_types::Timestamptz)]
    at: DateTime<Utc>,
}

#[derive(diesel::QueryableByName)]
struct HeartbeatRow {
    #[diesel(sql_type = sql_types::Timestamptz)]
    locked_until: DateTime<Utc>,
}

#[derive(diesel::QueryableByName)]
struct OutboxRow {
    #[diesel(sql_type = sql_types::Timestamptz)]
    at: DateTime<Utc>,
    #[diesel(sql_type = sql_types::Bool)]
    inserted: bool,
}

#[derive(diesel::QueryableByName)]
struct RetryRow {
    #[diesel(sql_type = sql_types::Bool)]
    dead: bool,
    #[diesel(sql_type = sql_types::Timestamptz)]
    due_at: DateTime<Utc>,
    #[diesel(sql_type = sql_types::Timestamptz)]
    at: DateTime<Utc>,
}

#[derive(diesel::QueryableByName)]
struct DoneRow {
    #[diesel(sql_type = sql_types::Bool)]
    done: bool,
}

// `sql_query(sql)` with the four ownership binds ($1..$4) applied.
macro_rules! owned_query {
    ($sql:expr, $lease:expr) => {
        diesel::sql_query($sql)
            .bind::<sql_types::BigInt, _>(&$lease.task_id())
            .bind::<sql_types::Text, _>($lease.worker_id())
            .bind::<sql_types::BigInt, _>(&$lease.lock_token())
            .bind::<sql_types::Uuid, _>(&$lease.installation_id())
    };
}

/// Lock the row by ownership identity (id, worker, token), waiting out any other holder. A stale
/// or fenced worker matches no row and is lost at once instead of queueing behind the current
/// owner; expiry is deliberately not part of the lock, it is checked by the guarded statement.
async fn lock_task_row(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
) -> Result<(), SchedulerError> {
    lock_task_row_by(
        conn,
        lease.installation_id(),
        lease.task_id(),
        lease.worker_id(),
        lease.lock_token(),
    )
    .await
}

async fn lock_task_row_by(
    conn: &mut AsyncPgConnection,
    installation_id: Uuid,
    task_id: TaskId,
    worker: &WorkerId,
    lock_token: LockToken,
) -> Result<(), SchedulerError> {
    diesel::sql_query(LOCK_ROW)
        .bind::<sql_types::BigInt, _>(&task_id)
        .bind::<sql_types::Text, _>(worker)
        .bind::<sql_types::BigInt, _>(&lock_token)
        .bind::<sql_types::Uuid, _>(&installation_id)
        .get_result::<IdRow>(conn)
        .await
        .map(|_| ())
        .map_err(|e| match e {
            diesel::result::Error::NotFound => SchedulerError::LostOwnership(task_id),
            e => e.into(),
        })
}

/// Run `BOUND` for this lease: every transition's first read, before it locks anything. With a
/// `budget` it is preceded by `set_timeouts(budget)`, so `BOUND`'s own read is bounded too.
/// No live lease under this token is `LostOwnership`, which the guarded statement would report.
async fn bound(
    conn: &mut AsyncPgConnection,
    task_id: TaskId,
    lock_token: LockToken,
    installation_id: Uuid,
    budget: Option<Duration>,
) -> Result<(), SchedulerError> {
    if let Some(budget) = budget {
        set_timeouts(conn, budget).await?;
    }
    let n = diesel::sql_query(BOUND)
        .bind::<sql_types::BigInt, _>(&task_id)
        .bind::<sql_types::BigInt, _>(&lock_token)
        .bind::<sql_types::Uuid, _>(&installation_id)
        .execute(conn)
        .await?;
    if n == 0 {
        return Err(SchedulerError::LostOwnership(task_id));
    }
    Ok(())
}

fn lost(lease: &TaskLease) -> SchedulerError {
    SchedulerError::LostOwnership(lease.task_id())
}

/// Task error text made safe to bind: PostgreSQL `TEXT` cannot hold NUL, and a bind failure would
/// roll back the whole transition, so each NUL becomes the two characters `\0`.
pub(crate) struct Diagnostic(String);

impl Diagnostic {
    pub(crate) fn new(s: &str) -> Self {
        Self(s.replace('\0', "\\0"))
    }
}

/// Close the attempt row for `lease`; exactly one must match or the caller's transaction rolls back.
async fn close_attempt(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
    close: &AttemptClose,
    at: DateTime<Utc>,
) -> Result<(), SchedulerError> {
    close_attempt_by(conn, lease.task_id(), lease.lock_token(), close, at).await
}

async fn close_attempt_by(
    conn: &mut AsyncPgConnection,
    task_id: TaskId,
    lock_token: LockToken,
    close: &AttemptClose,
    at: DateTime<Utc>,
) -> Result<(), SchedulerError> {
    let (outcome, error) = match close {
        AttemptClose::Done => (AttemptOutcome::Done, None),
        AttemptClose::Released => (AttemptOutcome::Released, None),
        AttemptClose::Failed { outcome, error } => {
            let outcome = match outcome {
                FailureOutcome::Retry => AttemptOutcome::Retry,
                FailureOutcome::Dead => AttemptOutcome::Dead,
                FailureOutcome::LeaseExpired => AttemptOutcome::LeaseExpired,
                FailureOutcome::Cancelled => AttemptOutcome::Cancelled,
            };
            (outcome, Some(error.as_str()))
        }
    };
    let n = diesel::sql_query(CLOSE_ATTEMPT)
        .bind::<sql_types::BigInt, _>(&task_id)
        .bind::<sql_types::BigInt, _>(&lock_token)
        .bind::<sql_types::Text, _>(outcome.as_str())
        .bind::<sql_types::Nullable<sql_types::Text>, _>(error)
        .bind::<sql_types::Timestamptz, _>(at)
        .execute(conn)
        .await?;
    if n == 1 {
        Ok(())
    } else {
        Err(SchedulerError::Invariant(
            "transition did not close exactly one attempt",
        ))
    }
}

/// Extend the lease to `duration` from now; returns the new `locked_until`.
///
#[doc = bounded_doc!()]
///
#[doc = isolation_doc!()]
pub async fn heartbeat(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
    duration: LeaseDuration,
) -> Result<DateTime<Utc>, SchedulerError> {
    let duration = pg_interval(duration.get())?;
    conn.transaction::<_, SchedulerError, _>(async |c| {
        bound(
            c,
            lease.task_id(),
            lease.lock_token(),
            lease.installation_id(),
            None,
        )
        .await?;
        lock_task_row(c, lease).await?;
        extend_lease(c, lease, duration).await
    })
    .await
}

/// [`heartbeat`] for the worker's lease keeper, which spawns it. Within [`heartbeat`]'s bounds,
/// it also bounds `lock_timeout` and `statement_timeout` by `lock_wait` for its transaction, so
/// its row lock statement cannot wait past the local deadline, but never raises a stricter
/// non-zero value the host set on the session.
/// Once it has the lock, it renews nothing if `stop` is cancelled: its dispatch has ended.
/// Either way it rolls back; a timeout is the database error, a cancelled `stop` is
/// `LostOwnership`.
#[doc(hidden)]
pub async fn heartbeat_bounded(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
    duration: LeaseDuration,
    lock_wait: Duration,
    stop: &CancellationToken,
) -> Result<DateTime<Utc>, SchedulerError> {
    let duration = pg_interval(duration.get())?;
    conn.transaction::<_, SchedulerError, _>(async |c| {
        // Before `BOUND`, whose read of the task table must wait at most `lock_wait` too.
        set_timeouts(c, lock_wait).await?;
        bound(
            c,
            lease.task_id(),
            lease.lock_token(),
            lease.installation_id(),
            None,
        )
        .await?;
        lock_task_row(c, lease).await?;
        if stop.is_cancelled() {
            return Err(lost(lease));
        }
        extend_lease(c, lease, duration).await
    })
    .await
}

/// The guarded `HEARTBEAT` update, after `lock_task_row` in the same transaction.
async fn extend_lease(
    c: &mut AsyncPgConnection,
    lease: &TaskLease,
    duration: PgInterval,
) -> Result<DateTime<Utc>, SchedulerError> {
    owned_query!(HEARTBEAT, lease)
        .bind::<sql_types::Interval, _>(duration)
        .get_result::<HeartbeatRow>(c)
        .await
        .map(|r| r.locked_until)
        .map_err(|e| match e {
            diesel::result::Error::NotFound => lost(lease),
            e => e.into(),
        })
}

/// `SELECT ... FOR UPDATE` on the owned row, for DB-contained handlers. The reaper skips the
/// row until the caller's transaction ends.
///
/// It must run inside a diesel-async transaction (`conn.transaction`); a raw `BEGIN` is not
/// one, and outside a transaction it returns [`SchedulerError::Config`] before any query.
/// Before it locks the row, it bounds the transaction's `lock_timeout`, `statement_timeout` and
/// `idle_in_transaction_session_timeout` by the lease left, for the rest of the transaction (a
/// stricter non-zero host setting is kept). Each statement and each idle gap is therefore limited
/// by the lease left at the call, so the server ends the session of a handler dropped
/// mid-transaction within that much time after its last statement, and of a call dropped
/// mid-flight, even while it waits for the lock, within two to three times that. Either releases
/// the row.
/// An expired lease is `LostOwnership` before any lock. Commit within the lease.
///
#[doc = isolation_doc!()]
pub async fn lock_owned(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
) -> Result<(), SchedulerError> {
    if AnsiTransactionManager::transaction_manager_status_mut(conn)
        .transaction_depth()?
        .is_none()
    {
        return Err(SchedulerError::Config(
            "lock_owned must run inside a transaction".into(),
        ));
    }
    bound(
        conn,
        lease.task_id(),
        lease.lock_token(),
        lease.installation_id(),
        None,
    )
    .await?;
    lock_task_row(conn, lease).await?;
    let rows = owned_query!(LOCK_OWNED, lease)
        .get_results::<IdRow>(conn)
        .await?;
    if rows.is_empty() {
        return Err(lost(lease));
    }
    Ok(())
}

/// Mark the task done and close its attempt.
///
#[doc = bounded_doc!()]
///
#[doc = isolation_doc!()]
pub async fn complete(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
) -> Result<(), SchedulerError> {
    complete_within(conn, lease, None).await
}

/// [`complete`] whose first statement is bounded by `budget` (the worker's lease left), so even
/// its initial read of the task cannot wait past it. `None` is [`complete`].
#[doc(hidden)]
pub async fn complete_within(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
    budget: Option<Duration>,
) -> Result<(), SchedulerError> {
    conn.transaction::<_, SchedulerError, _>(async |c| {
        bound(
            c,
            lease.task_id(),
            lease.lock_token(),
            lease.installation_id(),
            budget,
        )
        .await?;
        lock_task_row(c, lease).await?;
        let rows = owned_query!(COMPLETE, lease)
            .get_results::<AtRow>(c)
            .await?;
        let Some(row) = rows.into_iter().next() else {
            return Err(lost(lease));
        };
        close_attempt(c, lease, &AttemptClose::Done, row.at).await
    })
    .await
}

/// Return a running task to `queued` without counting this attempt (worker shutdown). `due_at` is
/// unchanged, so it is due at once and keeps its place.
///
#[doc = bounded_doc!()]
///
#[doc = isolation_doc!()]
pub async fn release(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
) -> Result<(), SchedulerError> {
    release_within(conn, lease, None).await
}

/// [`release`] whose first statement is bounded by `budget`. `None` is [`release`].
#[doc(hidden)]
pub async fn release_within(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
    budget: Option<Duration>,
) -> Result<(), SchedulerError> {
    conn.transaction::<_, SchedulerError, _>(async |c| {
        bound(
            c,
            lease.task_id(),
            lease.lock_token(),
            lease.installation_id(),
            budget,
        )
        .await?;
        lock_task_row(c, lease).await?;
        let rows = owned_query!(RELEASE, lease).get_results::<AtRow>(c).await?;
        let Some(row) = rows.into_iter().next() else {
            return Err(lost(lease));
        };
        close_attempt(c, lease, &AttemptClose::Released, row.at).await
    })
    .await
}

/// Complete and insert `command` into the outbox in one statement: the command, keyed by this
/// task row, with its topic, payload and pending rows. A `command_key` already in the outbox
/// fails with [`SchedulerError::OutboxConflict`] and rolls back the completion; the existing
/// command is untouched.
///
/// A retry cannot fix an `OutboxConflict`; classify it with `TaskError::permanent`.
///
/// Inside a host transaction this runs in a savepoint, and `OutboxConflict` rolls back only
/// that savepoint. Return the error out of the host transaction; a caller that catches it and
/// commits would commit its own writes without the completion.
///
#[doc = bounded_doc!()]
///
#[doc = isolation_doc!()]
pub async fn complete_with_outbox(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
    command: &OutboxCommand,
) -> Result<(), SchedulerError> {
    complete_with_outbox_within(conn, lease, command, None).await
}

/// [`complete_with_outbox`] whose first statement is bounded by `budget`. `None` is
/// [`complete_with_outbox`].
#[doc(hidden)]
pub async fn complete_with_outbox_within(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
    command: &OutboxCommand,
    budget: Option<Duration>,
) -> Result<(), SchedulerError> {
    conn.transaction::<_, SchedulerError, _>(async |c| {
        bound(
            c,
            lease.task_id(),
            lease.lock_token(),
            lease.installation_id(),
            budget,
        )
        .await?;
        lock_task_row(c, lease).await?;
        let rows = owned_query!(COMPLETE_WITH_OUTBOX, lease)
            .bind::<sql_types::Text, _>(&command.command_key)
            .bind::<sql_types::Text, _>(&command.topic)
            .bind::<sql_types::Jsonb, _>(&command.payload)
            .get_results::<OutboxRow>(c)
            .await?;
        let Some(row) = rows.into_iter().next() else {
            return Err(lost(lease));
        };
        if !row.inserted {
            return Err(SchedulerError::OutboxConflict {
                command_key: command.command_key.clone(),
            });
        }
        close_attempt(c, lease, &AttemptClose::Done, row.at).await
    })
    .await
}

/// Requeue after `delay` of PostgreSQL time, or mark dead when attempts are exhausted.
///
#[doc = bounded_doc!()]
///
#[doc = isolation_doc!()]
pub async fn retry(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
    error: &str,
    delay: Duration,
) -> Result<RetryOutcome, SchedulerError> {
    retry_within(conn, lease, error, delay, None).await
}

/// [`retry`] whose first statement is bounded by `budget`. `None` is [`retry`].
#[doc(hidden)]
pub async fn retry_within(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
    error: &str,
    delay: Duration,
    budget: Option<Duration>,
) -> Result<RetryOutcome, SchedulerError> {
    let delay = pg_interval(delay)?;
    let error = Diagnostic::new(error);
    conn.transaction::<_, SchedulerError, _>(async |c| {
        bound(
            c,
            lease.task_id(),
            lease.lock_token(),
            lease.installation_id(),
            budget,
        )
        .await?;
        lock_task_row(c, lease).await?;
        let rows = owned_query!(RETRY, lease)
            .bind::<sql_types::Interval, _>(delay)
            .bind::<sql_types::Text, _>(&error.0)
            .get_results::<RetryRow>(c)
            .await?;
        let Some(row) = rows.into_iter().next() else {
            return Err(lost(lease));
        };
        let dead = row.dead;
        let outcome = if dead {
            FailureOutcome::Dead
        } else {
            FailureOutcome::Retry
        };
        let close = AttemptClose::Failed {
            outcome,
            error: error.0.clone(),
        };
        close_attempt(c, lease, &close, row.at).await?;
        Ok(if dead {
            RetryOutcome::Dead
        } else {
            RetryOutcome::Queued { due_at: row.due_at }
        })
    })
    .await
}

/// Mark the task dead regardless of remaining attempts.
///
#[doc = bounded_doc!()]
///
#[doc = isolation_doc!()]
pub async fn fail_permanently(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
    error: &str,
) -> Result<(), SchedulerError> {
    fail_permanently_within(conn, lease, error, None).await
}

/// [`fail_permanently`] whose first statement is bounded by `budget`. `None` is
/// [`fail_permanently`].
#[doc(hidden)]
pub async fn fail_permanently_within(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
    error: &str,
    budget: Option<Duration>,
) -> Result<(), SchedulerError> {
    fail_owned(
        conn,
        lease.installation_id(),
        lease.task_id(),
        lease.worker_id(),
        lease.lock_token(),
        error,
        budget,
    )
    .await
}

/// [`fail_permanently`] keyed by the ownership identity alone (the queries read no attempt number).
pub(crate) async fn fail_owned(
    conn: &mut AsyncPgConnection,
    installation_id: Uuid,
    task_id: TaskId,
    worker: &WorkerId,
    lock_token: LockToken,
    error: &str,
    budget: Option<Duration>,
) -> Result<(), SchedulerError> {
    let error = Diagnostic::new(error);
    conn.transaction::<_, SchedulerError, _>(async |c| {
        bound(c, task_id, lock_token, installation_id, budget).await?;
        lock_task_row_by(c, installation_id, task_id, worker, lock_token).await?;
        let rows = diesel::sql_query(FAIL)
            .bind::<sql_types::BigInt, _>(&task_id)
            .bind::<sql_types::Text, _>(worker)
            .bind::<sql_types::BigInt, _>(&lock_token)
            .bind::<sql_types::Uuid, _>(&installation_id)
            .bind::<sql_types::Text, _>(&error.0)
            .get_results::<AtRow>(c)
            .await?;
        let Some(row) = rows.into_iter().next() else {
            return Err(SchedulerError::LostOwnership(task_id));
        };
        let close = AttemptClose::Failed {
            outcome: FailureOutcome::Dead,
            error: error.0.clone(),
        };
        close_attempt_by(c, task_id, lock_token, &close, row.at).await
    })
    .await
}

/// Whether this exact lease's token completed the task (for recovering from an ambiguous commit).
pub async fn completed_by(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
) -> Result<bool, SchedulerError> {
    Ok(diesel::sql_query(COMPLETED_BY)
        .bind::<sql_types::BigInt, _>(&lease.task_id())
        .bind::<sql_types::BigInt, _>(&lease.lock_token())
        .bind::<sql_types::Uuid, _>(&lease.installation_id())
        .get_result::<DoneRow>(conn)
        .await?
        .done)
}

/// The task's status while `lease`'s token still holds it, else `None` (claimed again, replayed,
/// or deleted). After a transition reports `LostOwnership`, `Done` means the handler completed
/// the task itself and `Cancelled` that an operator cancelled it.
pub async fn lease_status(
    conn: &mut AsyncPgConnection,
    lease: &TaskLease,
) -> Result<Option<TaskStatus>, SchedulerError> {
    diesel::sql_query(LEASE_STATUS)
        .bind::<sql_types::BigInt, _>(&lease.task_id())
        .bind::<sql_types::BigInt, _>(&lease.lock_token())
        .bind::<sql_types::Uuid, _>(&lease.installation_id())
        .get_result::<StatusRow>(conn)
        .await
        .optional()?
        .map(|r| {
            r.status
                .parse()
                .map_err(|_| SchedulerError::Invariant("unknown task status"))
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::panic::AssertUnwindSafe;
    use std::time::Duration;

    use diesel_async::AsyncConnection;
    use diesel_async::AsyncPgConnection;
    use diesel_async::SimpleAsyncConnection;
    use futures::FutureExt;
    use uuid::Uuid;

    use super::Diagnostic;
    use crate::EnqueueOptions;
    use crate::LeaseDuration;
    use crate::QueueName;
    use crate::SchedulerError;
    use crate::Task;
    use crate::TaskKey;
    use crate::TaskLease;
    use crate::TaskName;
    use crate::WorkerId;
    use crate::enqueue;
    use crate::store;

    #[test]
    fn diagnostic_escapes_every_nul() {
        assert_eq!(Diagnostic::new("a\0b\0").0, "a\\0b\\0");
    }

    struct Email;

    impl Task for Email {
        const NAME: &'static str = "email";
        type Args = serde_json::Value;
    }

    /// A scratch schema with migration `0001` installed, like `tests/common/mod.rs` gives the
    /// external suites. In-crate tests cannot share that module (it names the crate externally),
    /// so this provides just the single connection and schema this test needs.
    async fn scratch_schema() -> (AsyncPgConnection, String) {
        let _ = dotenvy::dotenv();
        let url = std::env::var("DATABASE_URL")
            .expect("DATABASE_URL must be set to run this test (PostgreSQL 13+)");
        let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
        let schema = format!("pgts_unit_{}", Uuid::new_v4().simple());
        let sql = format!(
            "CREATE SCHEMA \"{schema}\"; SET search_path TO \"{schema}\"; {}{}{}",
            include_str!("../../migrations/0001_create_queue_tables/up.sql"),
            include_str!("../../migrations/0003_admin/up.sql"),
            if cfg!(feature = "cron") {
                include_str!("../../migrations/0002_create_schedule_tables/up.sql")
            } else {
                ""
            },
        );
        conn.batch_execute(&sql)
            .await
            .expect("create scratch schema");
        (conn, schema)
    }

    #[tokio::test]
    async fn wrong_worker_cannot_complete() {
        let (mut conn, schema) = scratch_schema().await;
        // Catch any assertion failure so the scratch schema is dropped before unwinding.
        let result = AssertUnwindSafe(async {
            enqueue::<Email>(
                &mut conn,
                TaskKey::try_from("k").unwrap(),
                serde_json::json!({}),
                EnqueueOptions::immediate(),
            )
            .await
            .unwrap();
            let names = vec![TaskName::try_from(Email::NAME).unwrap()];
            let claimed = store::claim(
                &mut conn,
                &WorkerId::generate(),
                &QueueName::default(),
                &names,
                NonZeroU32::new(1).unwrap(),
                LeaseDuration::try_from(Duration::from_secs(60)).unwrap(),
            )
            .await
            .unwrap()
            .ready
            .pop()
            .unwrap();
            let task_id = claimed.lease.task_id();
            let before = store::task(&mut conn, task_id).await.unwrap().unwrap();
            let before_attempts = store::attempts(&mut conn, task_id).await.unwrap();
            // Right task and token, wrong worker: the ownership guard must fence it.
            let imposter = TaskLease::from_parts(
                claimed.lease.installation_id(),
                task_id,
                WorkerId::generate(),
                claimed.lease.lock_token(),
                claimed.lease.attempt_no(),
            );
            match store::complete(&mut conn, &imposter).await {
                Err(SchedulerError::LostOwnership(id)) => assert_eq!(id, imposter.task_id()),
                other => panic!("expected LostOwnership, got {other:?}"),
            }
            // The failed completion must leave the whole task row untouched. `TaskView` has
            // no `PartialEq`, so its `Debug` output is the stable projection of every field
            // (status, lease columns, attempts, due_at, last_error, updated_at, ...).
            let after = store::task(&mut conn, task_id).await.unwrap().unwrap();
            assert_eq!(
                format!("{after:?}"),
                format!("{before:?}"),
                "rejected completion changed the task row"
            );
            let after_attempts = store::attempts(&mut conn, task_id).await.unwrap();
            assert_eq!(after_attempts.len(), before_attempts.len());
            for (after, before) in after_attempts.iter().zip(&before_attempts) {
                assert_eq!(after.attempt_no, before.attempt_no);
                assert_eq!(after.lock_token, before.lock_token);
                assert_eq!(after.worker_id, before.worker_id);
                assert_eq!(after.started_at, before.started_at);
                assert_eq!(after.state, before.state);
            }
        })
        .catch_unwind()
        .await;
        let cleanup = conn
            .batch_execute(&format!(
                "SET search_path TO pg_catalog; DROP SCHEMA \"{schema}\" CASCADE"
            ))
            .await;
        match result {
            Err(payload) => {
                if let Err(error) = cleanup {
                    eprintln!("scratch schema cleanup failed: {error}");
                }
                std::panic::resume_unwind(payload);
            }
            Ok(()) => cleanup.expect("drop scratch schema"),
        }
    }
}
