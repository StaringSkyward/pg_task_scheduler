use std::num::NonZeroU32;
use std::time::Duration;

use chrono::DateTime;
use chrono::Utc;
use diesel::sql_types;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use uuid::Uuid;

use crate::error::SchedulerError;
use crate::ids::LockToken;
use crate::ids::QueueName;
use crate::ids::TaskId;
use crate::ids::TaskKey;
use crate::ids::TaskName;
use crate::ids::WorkerId;
use crate::models::AttemptNo;
use crate::models::ClaimedTask;
use crate::models::LeaseDuration;
use crate::models::MaxAttempts;
use crate::models::TaskLease;
use crate::models::interval_to_duration;
use crate::models::pg_interval;
use crate::store::bounds::require_autocommit;
use crate::store::transitions::fail_owned;

#[derive(diesel::QueryableByName)]
struct ClaimedRow {
    #[diesel(sql_type = sql_types::Uuid)]
    installation_id: Uuid,
    #[diesel(sql_type = sql_types::Nullable<sql_types::BigInt>)]
    id: Option<TaskId>,
    /// Raw: see [`claim`] for why a bad key must not fail the decode.
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    task_key: Option<String>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    task_name: Option<TaskName>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    queue: Option<QueueName>,
    /// Raw text, parsed per row: see [`claim`].
    #[diesel(sql_type = sql_types::Nullable<sql_types::Text>)]
    payload: Option<String>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Integer>)]
    attempts: Option<i32>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Integer>)]
    max_attempts: Option<i32>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::BigInt>)]
    lock_token: Option<LockToken>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Timestamptz>)]
    locked_until: Option<DateTime<Utc>>,
    #[diesel(sql_type = sql_types::Nullable<sql_types::Timestamptz>)]
    due_at: Option<DateTime<Utc>>,
    #[diesel(sql_type = sql_types::Timestamptz)]
    claimed_at: DateTime<Utc>,
}

// The claim and its attempt rows commit together (one statement). The outer LEFT JOIN yields a
// sentinel row when the installation exists but nothing is claimable, and no rows at all when
// queue_installation is empty.
#[doc(hidden)]
pub const CLAIM: &str = r#"
    WITH installation AS (
        SELECT id FROM queue_installation
    ), candidate AS (
        SELECT q.id, i.id AS installation_id
        FROM queue_tasks q CROSS JOIN installation i
        WHERE q.status = 'queued' AND q.due_at <= statement_timestamp() AND q.attempts < q.max_attempts
          AND q.queue = $5 AND q.task_name = ANY($1)
          AND NOT EXISTS (SELECT 1 FROM queue_pauses WHERE queue = $5)
        ORDER BY q.priority DESC, q.due_at ASC, q.id ASC
        LIMIT $2
        FOR UPDATE OF q SKIP LOCKED
    ), claimed AS (
        UPDATE queue_tasks AS q
        SET status = 'running', attempts = q.attempts + 1, locked_by = $3,
            lock_token = q.lock_token + 1,
            locked_until = clock_timestamp() + $4::interval, updated_at = statement_timestamp()
        FROM candidate AS c WHERE q.id = c.id
        RETURNING q.id, q.task_key, q.task_name, q.queue, q.attempts, q.max_attempts,
                  q.lock_token, q.locked_until, q.due_at, c.installation_id
    ), recorded AS (
        INSERT INTO queue_task_attempts (task_id, attempt_no, lock_token, worker_id)
        SELECT id, attempts, lock_token, $3 FROM claimed
        RETURNING task_id
    ), ready AS (
        SELECT claimed.*, p.payload::text AS payload
        FROM claimed JOIN queue_task_payloads p ON p.task_id = claimed.id
        WHERE EXISTS (SELECT 1 FROM recorded WHERE recorded.task_id = claimed.id)
    )
    SELECT i.id AS installation_id,
           r.id, r.task_key, r.task_name, r.queue, r.payload, r.attempts, r.max_attempts,
           r.lock_token, r.locked_until, r.due_at,
           statement_timestamp() AS claimed_at
    FROM installation i LEFT JOIN ready r ON TRUE
    ORDER BY r.id
"#;

/// What one [`claim`] leased: the rows ready to run, and the rows it could not convert.
#[derive(Debug, Clone)]
pub struct ClaimBatch {
    /// Leased rows that converted cleanly, ready for their handlers.
    pub ready: Vec<ClaimedTask>,
    /// Leased rows that failed conversion; [`dead_letter`] each one.
    pub poisoned: Vec<PoisonedClaim>,
}

/// A row [`claim`] leased but could not turn into a [`ClaimedTask`]: a bad `task_key`, a
/// payload `serde_json` rejects, or a stored count that is not positive. It is still
/// `running` under this lease.
#[derive(Clone)]
pub struct PoisonedClaim {
    installation_id: Uuid,
    task_id: TaskId,
    worker_id: WorkerId,
    lock_token: LockToken,
    /// Why the row cannot run, recorded as its error when dead-lettered.
    pub reason: String,
}

impl std::fmt::Debug for PoisonedClaim {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PoisonedClaim")
            .field("task_id", &self.task_id)
            .field("worker_id", &self.worker_id)
            .field("lock_token", &"<redacted>")
            .field("reason", &self.reason)
            .finish()
    }
}

impl PoisonedClaim {
    /// The leased task.
    pub fn task_id(&self) -> TaskId {
        self.task_id
    }

    /// The worker that holds the lease.
    pub fn worker_id(&self) -> &WorkerId {
        &self.worker_id
    }

    /// The lease's token.
    pub fn lock_token(&self) -> LockToken {
        self.lock_token
    }

    pub(crate) fn installation_id(&self) -> Uuid {
        self.installation_id
    }
}

/// Atomically claim up to `limit` due tasks of `queue` whose name is in `task_names`,
/// leasing each for `lease` of PostgreSQL time.
///
/// `claim` requires an autocommit connection. Its lease is usable as soon as it returns, so it
/// must have committed: if an outer transaction rolled the claim back, the task's next claim
/// would reuse the same [`LockToken`], and a kept lease of the same worker could complete it.
/// Inside a transaction opened through diesel-async's API (`conn.transaction`,
/// `begin_test_transaction`) it returns [`SchedulerError::Config`] before its statement runs. A
/// `BEGIN` sent as raw SQL goes undetected; don't call `claim` inside one. [`enqueue`] and the
/// lease transitions such as [`complete`] do take part in your transaction.
///
/// A missing `queue_installation` row returns [`SchedulerError::Invariant`].
///
/// Rows that fail conversion come back in [`ClaimBatch::poisoned`], still leased and
/// untouched, so the healthy rows are never held up behind them. Callers of `claim` itself
/// should [`dead_letter`] each one after dispatching the ready rows; one they leave stays
/// `running` until its lease expires, the reaper requeues it, and a later claim poisons it
/// again until its attempts run out. [`Scheduler`](crate::Scheduler) dead-letters them for you, one batch at a time; rows
/// claimed while it is busy are left to the reaper.
///
/// [`enqueue`]: crate::enqueue
/// [`complete`]: crate::store::complete
pub async fn claim(
    conn: &mut AsyncPgConnection,
    worker: &WorkerId,
    queue: &QueueName,
    task_names: &[TaskName],
    limit: NonZeroU32,
    lease: LeaseDuration,
) -> Result<ClaimBatch, SchedulerError> {
    require_autocommit(conn, "claim requires")?;
    claim_in_transaction(conn, worker, queue, task_names, limit, lease).await
}

/// [`claim`] without its autocommit check, for the worker, which runs it inside `bounded`. The
/// caller must commit before it uses the batch, and drop the batch if the commit fails.
pub(crate) async fn claim_in_transaction(
    conn: &mut AsyncPgConnection,
    worker: &WorkerId,
    queue: &QueueName,
    task_names: &[TaskName],
    limit: NonZeroU32,
    lease: LeaseDuration,
) -> Result<ClaimBatch, SchedulerError> {
    let rows = diesel::sql_query(CLAIM)
        .bind::<sql_types::Array<sql_types::Text>, _>(task_names)
        .bind::<sql_types::BigInt, _>(i64::from(limit.get()))
        .bind::<sql_types::Text, _>(worker)
        .bind::<sql_types::Interval, _>(pg_interval(lease.get())?)
        .bind::<sql_types::Text, _>(queue)
        .get_results::<ClaimedRow>(conn)
        .await?;
    if rows.is_empty() {
        return Err(SchedulerError::Invariant("missing queue_installation row"));
    }
    let mut batch = ClaimBatch {
        ready: Vec::with_capacity(rows.len()),
        poisoned: Vec::new(),
    };
    for r in rows {
        if r.id.is_none() {
            continue;
        }
        // A public claim has already committed, so a row that fails conversion must not fail the
        // call: that would strand the whole batch running until its leases expire. JSONB accepts
        // numbers serde_json rejects, so a raw-SQL producer can store such rows; a bad task_key
        // needs the identifier CHECK dropped by hand. Return that one row as poisoned, and the
        // rest as ready.
        match convert(r, worker)? {
            Ok(task) => batch.ready.push(task),
            Err(poisoned) => batch.poisoned.push(poisoned),
        }
    }
    Ok(batch)
}

fn convert(
    r: ClaimedRow,
    worker: &WorkerId,
) -> Result<Result<ClaimedTask, PoisonedClaim>, SchedulerError> {
    fn required<T>(value: Option<T>) -> Result<T, SchedulerError> {
        value.ok_or(SchedulerError::Invariant("claimed row missing column"))
    }
    let installation_id = r.installation_id;
    let claimed_at = r.claimed_at;
    let id = required(r.id)?;
    let task_key = required(r.task_key)?;
    let task_name = required(r.task_name)?;
    let queue = required(r.queue)?;
    let payload = required(r.payload)?;
    let attempts = required(r.attempts)?;
    let max_attempts = required(r.max_attempts)?;
    let lock_token = required(r.lock_token)?;
    let locked_until = required(r.locked_until)?;
    let due_at = required(r.due_at)?;
    let outcome = (|| -> Result<ClaimedTask, PoisonedClaim> {
        let poisoned = |reason: String| PoisonedClaim {
            installation_id,
            task_id: id,
            worker_id: worker.clone(),
            lock_token,
            reason,
        };
        // Unreachable through the schema (`attempts >= 0` and the claim increments it); kept as a
        // row-local guard.
        let attempt_no = AttemptNo::from_db_i32(attempts)
            .map_err(|_| poisoned("invalid attempt_no: stored value is not positive".into()))?;
        let task_key =
            TaskKey::try_from(task_key).map_err(|e| poisoned(format!("invalid task_key: {e}")))?;
        let payload = serde_json::from_str(&payload)
            .map_err(|e| poisoned(format!("invalid payload: {e}")))?;
        let max_attempts = MaxAttempts::from_db_i32(max_attempts)
            .map_err(|_| poisoned("invalid max_attempts: stored value is not positive".into()))?;
        Ok(ClaimedTask {
            lease: TaskLease::from_parts(
                installation_id,
                id,
                worker.clone(),
                lock_token,
                attempt_no,
            ),
            task_key,
            task_name,
            queue,
            payload,
            max_attempts,
            due_at,
            claimed_at,
            locked_until,
        })
    })();
    Ok(outcome)
}

/// Fail a [`PoisonedClaim`] permanently (`dead`), with its reason as the error, while its
/// lease still holds. [`SchedulerError::LostOwnership`] once the lease has expired or moved on.
///
#[doc = bounded_doc!()]
pub async fn dead_letter(
    conn: &mut AsyncPgConnection,
    claim: &PoisonedClaim,
) -> Result<(), SchedulerError> {
    dead_letter_within(conn, claim, None).await
}

/// [`dead_letter`] whose first statement is bounded by `budget`. `None` is [`dead_letter`].
#[doc(hidden)]
pub async fn dead_letter_within(
    conn: &mut AsyncPgConnection,
    claim: &PoisonedClaim,
    budget: Option<Duration>,
) -> Result<(), SchedulerError> {
    fail_owned(
        conn,
        claim.installation_id(),
        claim.task_id(),
        claim.worker_id(),
        claim.lock_token(),
        &claim.reason,
        budget,
    )
    .await
}

#[derive(diesel::QueryableByName)]
struct WaitRow {
    #[diesel(sql_type = sql_types::Nullable<sql_types::Interval>)]
    wait: Option<diesel::pg::data_types::PgInterval>,
}

// Bare `min(due_at)` per queue lets PostgreSQL use queue_tasks_due_idx (an expression inside min()
// would scan every queued row, and `queue = ANY(..)` would scan every row of those queues). NULL on
// no rows is preserved; `interval_to_duration` clamps overdue to zero.
/// Time until the earliest queued task in `queues` for `task_names` is due (zero if
/// one already is), or `None` if there is none.
pub async fn next_due_in(
    conn: &mut AsyncPgConnection,
    queues: &[QueueName],
    task_names: &[TaskName],
) -> Result<Option<Duration>, SchedulerError> {
    let row = diesel::sql_query(
        "SELECT min(next.due_at) - now() AS wait \
         FROM (SELECT queue FROM unnest($1::text[]) AS u(queue) \
               WHERE NOT EXISTS (SELECT 1 FROM queue_pauses p WHERE p.queue = u.queue)) AS q \
         CROSS JOIN LATERAL ( \
             SELECT min(due_at) AS due_at FROM queue_tasks \
             WHERE status = 'queued' AND queue = q.queue \
               AND attempts < max_attempts AND task_name = ANY($2) \
         ) AS next",
    )
    .bind::<sql_types::Array<sql_types::Text>, _>(
        queues.iter().map(QueueName::as_str).collect::<Vec<_>>(),
    )
    .bind::<sql_types::Array<sql_types::Text>, _>(task_names)
    .get_result::<WaitRow>(conn)
    .await?;
    Ok(row.wait.map(interval_to_duration))
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::time::Duration;

    use diesel_async::AsyncConnection;
    use diesel_async::AsyncPgConnection;
    use diesel_async::RunQueryDsl;
    use diesel_async::SimpleAsyncConnection;
    use uuid::Uuid;

    use super::ClaimBatch;
    use super::PoisonedClaim;
    use crate::LeaseDuration;
    use crate::QueueName;
    use crate::SchedulerError;
    use crate::TaskName;
    use crate::WorkerId;
    use crate::ids::LockToken;
    use crate::ids::TaskId;
    use crate::models::AttemptState;
    use crate::models::TaskState;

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

    async fn drop_schema(conn: &mut AsyncPgConnection, schema: &str) {
        conn.batch_execute(&format!(
            "SET search_path TO pg_catalog; DROP SCHEMA \"{schema}\" CASCADE"
        ))
        .await
        .expect("drop scratch schema");
    }

    async fn poison_and_claim(conn: &mut AsyncPgConnection, worker: &WorkerId) -> PoisonedClaim {
        conn.batch_execute(
            "WITH t AS (INSERT INTO queue_tasks (task_key, task_name) \
             VALUES ('bad', 'email') RETURNING id), p AS (\
             INSERT INTO queue_task_payloads (task_id, payload) \
             SELECT id, '{\"x\":1e500}'::jsonb FROM t) SELECT id FROM t",
        )
        .await
        .unwrap();
        let batch = super::claim(
            conn,
            worker,
            &QueueName::default(),
            &[TaskName::try_from("email").unwrap()],
            NonZeroU32::new(1).unwrap(),
            LeaseDuration::try_from(Duration::from_secs(60)).unwrap(),
        )
        .await
        .unwrap();
        assert!(batch.ready.is_empty());
        batch.poisoned.into_iter().next().unwrap()
    }

    #[tokio::test]
    async fn poisoned_claim_from_another_installation_is_not_dead_lettered() {
        let (mut a, schema_a) = scratch_schema().await;
        let (mut b, schema_b) = scratch_schema().await;
        let worker = WorkerId::generate();
        let claim_a = poison_and_claim(&mut a, &worker).await;
        let claim_b = poison_and_claim(&mut b, &worker).await;
        assert_eq!(claim_a.task_id(), claim_b.task_id());
        assert_eq!(claim_a.lock_token(), claim_b.lock_token());

        let r = super::dead_letter(&mut b, &claim_a).await;
        assert!(
            matches!(r, Err(SchedulerError::LostOwnership(id)) if id == claim_a.task_id()),
            "{r:?}"
        );
        let view = crate::store::task(&mut b, claim_b.task_id())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(view.state, TaskState::Running { .. }),
            "{:?}",
            view.state
        );
        let attempts = crate::store::attempts(&mut b, claim_b.task_id())
            .await
            .unwrap();
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].state, AttemptState::Open);

        drop_schema(&mut a, &schema_a).await;
        drop_schema(&mut b, &schema_b).await;
    }

    #[tokio::test]
    async fn claim_fails_without_an_installation_row_and_leaves_tasks_untouched() {
        #[derive(diesel::QueryableByName)]
        struct IdRow {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            id: TaskId,
        }

        let (mut conn, schema) = scratch_schema().await;
        let task_id = diesel::sql_query(
            "WITH t AS (INSERT INTO queue_tasks (task_key, task_name) \
             VALUES ('k', 'email') RETURNING id), p AS (\
             INSERT INTO queue_task_payloads (task_id, payload) \
             SELECT id, '{}'::jsonb FROM t) SELECT id FROM t",
        )
        .get_result::<IdRow>(&mut conn)
        .await
        .unwrap()
        .id;
        conn.batch_execute("DELETE FROM queue_installation")
            .await
            .unwrap();
        let result = super::claim(
            &mut conn,
            &WorkerId::generate(),
            &QueueName::default(),
            &[TaskName::try_from("email").unwrap()],
            NonZeroU32::new(1).unwrap(),
            LeaseDuration::try_from(Duration::from_secs(60)).unwrap(),
        )
        .await;
        let err = result.expect_err("claim must fail without an installation row");
        assert!(matches!(err, SchedulerError::Invariant(_)), "{err:?}");

        let task = crate::store::task(&mut conn, task_id)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(task.state, TaskState::Queued), "{:?}", task.state);
        assert_eq!(task.attempts, 0);
        assert!(
            crate::store::attempts(&mut conn, task_id)
                .await
                .unwrap()
                .is_empty()
        );

        // Empty queue with no installation row still fails closed.
        conn.batch_execute("DELETE FROM queue_tasks").await.unwrap();
        let result = super::claim(
            &mut conn,
            &WorkerId::generate(),
            &QueueName::default(),
            &[TaskName::try_from("email").unwrap()],
            NonZeroU32::new(1).unwrap(),
            LeaseDuration::try_from(Duration::from_secs(60)).unwrap(),
        )
        .await;
        let err = result.expect_err("claim must fail without an installation row");
        assert!(matches!(err, SchedulerError::Invariant(_)), "{err:?}");

        // With the installation row restored, an idle queue is still an Ok(empty) batch.
        conn.batch_execute("INSERT INTO queue_installation DEFAULT VALUES")
            .await
            .unwrap();
        let batch = super::claim(
            &mut conn,
            &WorkerId::generate(),
            &QueueName::default(),
            &[TaskName::try_from("email").unwrap()],
            NonZeroU32::new(1).unwrap(),
            LeaseDuration::try_from(Duration::from_secs(60)).unwrap(),
        )
        .await
        .unwrap();
        assert!(batch.ready.is_empty());
        assert!(batch.poisoned.is_empty());
        drop_schema(&mut conn, &schema).await;
    }

    #[test]
    fn debug_redacts_lock_token() {
        let claim = PoisonedClaim {
            installation_id: Uuid::new_v4(),
            task_id: TaskId(1),
            worker_id: WorkerId::try_from("w").unwrap(),
            lock_token: LockToken(987654321),
            reason: "bad payload".into(),
        };
        let batch = ClaimBatch {
            ready: Vec::new(),
            poisoned: vec![claim.clone()],
        };
        for debug in [format!("{claim:?}"), format!("{batch:?}")] {
            assert!(!debug.contains("987654321"), "{debug}");
            assert!(debug.contains("<redacted>"), "{debug}");
        }
    }
}
