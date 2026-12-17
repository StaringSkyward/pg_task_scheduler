#![allow(dead_code)]
//! Integration-test harness.
//!
//! Each [`TestDb`] gets its own randomly-named Postgres schema on a shared
//! database. Every connection handed out by the pool sets `search_path` to that
//! schema via diesel-async's `ManagerConfig::custom_setup`, so all queries
//! resolve into the per-test schema. This isolates concurrent tests on one
//! database.
//!
//! This is test code: `unwrap`/`expect` are intentional (fail loudly). The one
//! place we must be careful is the `custom_setup` error mapping, which maps a
//! failed `SET search_path` into the connection error type rather than
//! swallowing it.
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use chrono::DateTime;
use chrono::Utc;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::pooled_connection::ManagerConfig;
use diesel_async::pooled_connection::deadpool::Pool;
use diesel_async::pooled_connection::deadpool::PoolBuilder;
use uuid::Uuid;

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// A cron whose next slot (1 January) never arrives mid-test. A frequent one is due again when a
/// test straddles its slot, and the materializer then rightly inserts that occurrence too.
pub const YEARLY: &str = "0 0 1 1 *";

/// A checked lease for store calls; panics on an out-of-range test value.
pub fn lease(d: std::time::Duration) -> pg_task_scheduler::LeaseDuration {
    pg_task_scheduler::LeaseDuration::try_from(d).unwrap()
}

/// A valid audit operator for store calls.
pub fn op() -> pg_task_scheduler::OperatorName {
    pg_task_scheduler::OperatorName::try_from("op").unwrap()
}

/// A valid audit reason for store calls.
pub fn why() -> pg_task_scheduler::ActionReason {
    pg_task_scheduler::ActionReason::try_from("why").unwrap()
}

/// Add the required empty payload row to one task insert without a `RETURNING` clause.
pub fn with_payloads(insert: &str) -> String {
    format!(
        "WITH t AS ({insert} RETURNING id) \
         INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{{}}'::jsonb FROM t"
    )
}

/// Add the required topic `'t'` and payload `'{}'` rows, and the pending rows when `pending`,
/// to one outbox insert without a `RETURNING` clause.
pub fn with_outbox(insert: &str, pending: bool) -> String {
    let pend = if pending {
        ", q AS (INSERT INTO queue_outbox_pending (outbox_id) SELECT id FROM o)"
    } else {
        ""
    };
    format!(
        "WITH o AS ({insert} RETURNING id), \
         t AS (INSERT INTO queue_outbox_topics (outbox_id, topic) SELECT id, 't' FROM o){pend} \
         INSERT INTO queue_outbox_payloads (outbox_id, payload) SELECT id, '{{}}'::jsonb FROM o"
    )
}

/// SQL for a dead `send` task with error `boom` whose one retry started 30 minutes ago, and two
/// newer attempts that succeeded: with a count cap of 2, only the attempt scan is cut short, and
/// the retry lies beyond it.
pub const RETRY_BEYOND_THE_CAP: &str = "\
    WITH t AS (INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
        VALUES ('k', 'send', 'dead', now()) RETURNING id), \
    p AS (INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t), \
    e AS (INSERT INTO queue_task_errors (task_id, last_error) SELECT id, 'boom' FROM t) \
    INSERT INTO queue_task_attempts \
        (task_id, attempt_no, lock_token, worker_id, started_at, finished_at, outcome, error) \
    SELECT id, g, g, 'w', now() - CASE g WHEN 1 THEN interval '30 minutes' ELSE interval '1 minute' END, \
        now(), CASE g WHEN 1 THEN 'retry' ELSE 'done' END, CASE g WHEN 1 THEN 'boom' END \
    FROM t, generate_series(1, 3) g";

/// SQL for a dead `send` task, the database's first, with `n` attempts whose numbers repeat as
/// after a replay, and `n` admin actions, every third one bulk. Attempt `g` ran on worker `w-g-`
/// and action `g` has reason `r-g-`. A second task has its own newer attempt and action.
pub fn long_history(n: u32) -> String {
    format!(
        "{}; \
         INSERT INTO queue_task_attempts \
             (task_id, attempt_no, lock_token, worker_id, finished_at, outcome) \
         SELECT 1, 1 + g % 3, g, 'w-' || g || '-', now(), 'released' FROM generate_series(1, {n}) g \
         UNION ALL SELECT 2, 1, {n} + 1, 'other', now(), 'released'; \
         INSERT INTO queue_admin_actions \
             (action, task_id, task_name, queue, max_task_id, error_filter, operator, reason) \
         SELECT 'replay', CASE WHEN g % 3 > 0 THEN 1 END, 'send', 'default', \
             CASE WHEN g % 3 = 0 THEN 1 END, CASE WHEN g % 3 = 0 THEN 'any' END, 'ops', \
             'r-' || g || '-' \
         FROM generate_series(1, {n}) g ORDER BY g; \
         INSERT INTO queue_admin_actions (action, task_id, task_name, queue, operator, reason) \
         VALUES ('cancel', 2, 'send', 'default', 'ops', 'other'); \
         INSERT INTO queue_admin_action_tasks (action_id, action, task_id) \
         SELECT id, 'replay', 1 FROM queue_admin_actions WHERE bulk",
        with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             VALUES ('long', 'send', 'dead', now()), ('other', 'send', 'dead', now())"
        )
    )
}

pub fn database_url() -> String {
    // Load `.env` exactly once. `std::sync::Once` gives a happens-before edge so
    // concurrent tests don't race on env mutation (relevant under edition 2024),
    // and `dotenvy` never overrides a var already set in the real environment, so
    // CI that exports DATABASE_URL still wins.
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let _ = dotenvy::dotenv();
    });
    std::env::var("DATABASE_URL")
        .expect("DATABASE_URL must be set (via the environment or a .env file) to run integration tests (PostgreSQL 13+)")
}

/// `url` with its user and password replaced.
pub fn url_for_role(url: &str, role: &str, password: &str) -> String {
    let (scheme, rest) = url.split_once("://").expect("DATABASE_URL has a scheme");
    let host = rest.split_once('@').map_or(rest, |(_, host)| host);
    format!("{scheme}://{role}:{password}@{host}")
}

fn unique_schema() -> String {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("pgts_test_{}_{n}", std::process::id())
}

/// A pool manager whose every connection pins `search_path` to `schema`, then runs the SQL
/// `setup` (may be empty).
///
/// diesel-async `SetupCallback<C>`:
///   Box<dyn Fn(&str) -> future::BoxFuture<diesel::ConnectionResult<C>> + Send + Sync>
/// i.e. an `Fn` (callable repeatedly, once per established connection),
/// `Send + Sync`, taking the URL by `&str` and returning a `Send` boxed
/// future of `Result<AsyncPgConnection, diesel::result::ConnectionError>`.
fn schema_manager(
    url: &str,
    schema: &str,
    setup: &str,
) -> AsyncDieselConnectionManager<AsyncPgConnection> {
    let session_setup = format!("SET search_path TO \"{schema}\"; {setup}");
    let mut config = ManagerConfig::default();
    config.custom_setup = Box::new(move |url| {
        let setup = session_setup.clone();
        Box::pin(async move {
            use diesel::ConnectionError;
            let mut conn = AsyncPgConnection::establish(url).await?;
            conn.batch_execute(&setup)
                .await
                // Map a setup failure into the connection error type
                // (a `diesel::result::Error` -> `ConnectionError`), so a
                // broken setup surfaces as a pool/connection error rather
                // than being silently swallowed.
                .map_err(ConnectionError::CouldntSetupConfiguration)?;
            Ok(conn)
        })
    });
    AsyncDieselConnectionManager::new_with_config(url, config)
}

/// A Deadpool builder on [`schema_manager`].
fn schema_pool(url: &str, schema: &str, setup: &str) -> PoolBuilder<AsyncPgConnection> {
    Pool::builder(schema_manager(url, schema, setup))
}

pub struct TestDb {
    pub pool: Pool<AsyncPgConnection>,
    pub schema: String,
}

impl TestDb {
    pub async fn new() -> Self {
        let db = Self::bare().await;
        db.install(include_str!(
            "../../migrations/0001_create_queue_tables/up.sql"
        ))
        .await;
        db.install(include_str!("../../migrations/0003_admin/up.sql"))
            .await;
        #[cfg(feature = "cron")]
        db.install(include_str!(
            "../../migrations/0002_create_schedule_tables/up.sql"
        ))
        .await;
        db
    }

    /// The schema `schema`, which need not exist yet, through the tests' own database user.
    pub fn on_schema(schema: String) -> Self {
        let pool = schema_pool(&database_url(), &schema, "")
            .build()
            .expect("pool");
        TestDb { pool, schema }
    }

    /// A schema with nothing installed; pair with [`TestDb::install`].
    pub async fn bare() -> Self {
        let url = database_url();
        let schema = unique_schema();

        // One-off admin connection: create the per-test schema.
        let mut admin = AsyncPgConnection::establish(&url).await.expect("connect");
        diesel::sql_query(format!("CREATE SCHEMA \"{schema}\""))
            .execute(&mut admin)
            .await
            .expect("create schema");

        Self::on_schema(schema)
    }

    /// Another pool on this schema, of at most `max_size` connections. `self.pool.resize`
    /// cannot do this: deadpool 0.13's `resize` forgets permits only for connections that exist when it is called, never later.
    pub fn sized_pool(&self, max_size: usize) -> Pool<AsyncPgConnection> {
        schema_pool(&database_url(), &self.schema, "")
            .max_size(max_size)
            .build()
            .expect("pool")
    }

    /// This schema's connection manager, for building a pool other than Deadpool.
    pub fn manager(&self) -> AsyncDieselConnectionManager<AsyncPgConnection> {
        schema_manager(&database_url(), &self.schema, "")
    }

    /// Like [`TestDb::sized_pool`], but every session starts with the libpq `options` string,
    /// for example `"-c statement_timeout=200"`: a host's own session settings.
    pub fn pool_with_options(&self, max_size: usize, options: &str) -> Pool<AsyncPgConnection> {
        let url = database_url();
        let sep = if url.contains('?') { '&' } else { '?' };
        let url = format!("{url}{sep}options={}", options.replace(' ', "%20"));
        schema_pool(&url, &self.schema, "")
            .max_size(max_size)
            .build()
            .expect("pool")
    }

    /// Like [`TestDb::sized_pool`], but every session runs `LISTEN <channel>` in its setup: a
    /// host that listens on its pooled sessions.
    pub fn pool_listening_on(&self, channel: &str, max_size: usize) -> Pool<AsyncPgConnection> {
        schema_pool(&database_url(), &self.schema, &format!("LISTEN {channel}"))
            .max_size(max_size)
            .build()
            .expect("pool")
    }

    /// A session outside the pool holding `ACCESS EXCLUSIVE` on this schema's `table` in an
    /// open transaction; `COMMIT` on it (or drop it) to release the lock.
    pub async fn lock_table(&self, table: &str) -> AsyncPgConnection {
        let mut conn = AsyncPgConnection::establish(&database_url())
            .await
            .expect("connect");
        conn.batch_execute(&format!(
            "BEGIN; LOCK TABLE \"{}\".{table} IN ACCESS EXCLUSIVE MODE",
            self.schema
        ))
        .await
        .expect("lock table");
        conn
    }

    /// A connection whose unqualified `pg_notify` raises `notify refused`: the schema holds its
    /// own `pg_notify(text, text)`, and `search_path` lists the schema before `pg_catalog`
    /// (otherwise PostgreSQL searches `pg_catalog` first). The function lives in the test
    /// schema only, because the database is shared by parallel tests.
    pub async fn conn_with_failing_notify(&self) -> AsyncPgConnection {
        let schema = &self.schema;
        let mut conn = AsyncPgConnection::establish(&database_url())
            .await
            .expect("connect");
        conn.batch_execute(&format!(
            "CREATE FUNCTION \"{schema}\".pg_notify(text, text) RETURNS void \
             LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'notify refused'; END $$; \
             SET search_path TO \"{schema}\", pg_catalog"
        ))
        .await
        .expect("failing notify");
        conn
    }

    /// Install a trigger that records the transaction-local timeout settings of each `event`
    /// (`INSERT`, `UPDATE` or `DELETE`) row on `table` in `captured_settings`, so a test can
    /// prove the transaction bounds were installed. Each call empties the record and replaces
    /// the trigger an earlier call put on `table`.
    pub async fn capture_settings(&self, table: &str, event: &str) {
        let mut conn = self.pool.get().await.unwrap();
        conn.batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS captured_settings (
                 lock_timeout interval NOT NULL,
                 statement_timeout interval NOT NULL,
                 idle interval NOT NULL
             );
             TRUNCATE captured_settings;
             CREATE OR REPLACE FUNCTION capture_settings() RETURNS trigger
             LANGUAGE plpgsql AS $$
             BEGIN
                 INSERT INTO captured_settings VALUES (
                     current_setting('lock_timeout')::interval,
                     current_setting('statement_timeout')::interval,
                     current_setting('idle_in_transaction_session_timeout')::interval);
                 RETURN COALESCE(NEW, OLD);
             END $$;
             DROP TRIGGER IF EXISTS capture_settings ON {table};
             CREATE TRIGGER capture_settings BEFORE {event} ON {table}
             FOR EACH ROW EXECUTE FUNCTION capture_settings()"
        ))
        .await
        .unwrap();
    }

    /// Assert [`TestDb::capture_settings`] recorded exactly one row with these intervals.
    pub async fn assert_captured_settings(&self, lock: &str, statement: &str, idle: &str) {
        assert_eq!(
            self.scalar(&format!(
                "SELECT count(*) AS n FROM captured_settings \
                 WHERE lock_timeout = interval '{lock}' \
                   AND statement_timeout = interval '{statement}' \
                   AND idle = interval '{idle}'"
            ))
            .await,
            1,
            "captured transaction timeouts were not {lock} / {statement} / {idle}"
        );
    }

    /// Run one migration's SQL in the test schema.
    pub async fn install(&self, sql: &str) {
        let mut conn = self.pool.get().await.expect("conn");
        conn.batch_execute(sql).await.expect("install migration");
    }

    pub async fn cleanup(&self) {
        // Drop the idle pooled connections first. One left idle in a transaction (a dropped
        // handler or transaction future) would hold its locks, and DROP SCHEMA would wait on
        // them forever.
        self.pool.close();
        if let Ok(mut admin) = AsyncPgConnection::establish(&database_url()).await {
            let _ = diesel::sql_query(format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", self.schema))
                .execute(&mut admin)
                .await;
        }
    }

    /// Drop one of the migrations' named constraints, so a test can store a value the
    /// identifier CHECKs reject: a database whose CHECK was dropped by hand.
    pub async fn drop_constraint(&self, table: &str, constraint: &str) {
        let mut conn = self.pool.get().await.unwrap();
        diesel::sql_query(format!("ALTER TABLE {table} DROP CONSTRAINT {constraint}"))
            .execute(&mut conn)
            .await
            .unwrap();
    }

    /// Run a `SELECT ... AS n` count query and return `n`.
    pub async fn scalar(&self, sql: &str) -> i64 {
        let mut conn = self.pool.get().await.unwrap();
        diesel::sql_query(sql)
            .get_result::<CountRow>(&mut conn)
            .await
            .unwrap()
            .n
    }

    /// Insert a job whose task name is its schedule name; returns its id. Cron validated
    /// by the DB only — pass valid cron.
    pub async fn insert_job(&self, name: &str, cron: &str, next_run_at: DateTime<Utc>) -> Uuid {
        self.insert_job_full(name, name, cron, next_run_at, 3, false)
            .await
    }

    /// Insert a job and its cursor, plus a pause row when `is_paused`; returns its id.
    pub async fn insert_job_full(
        &self,
        name: &str,
        task_name: &str,
        cron: &str,
        next_run_at: DateTime<Utc>,
        max_attempts: i32,
        is_paused: bool,
    ) -> Uuid {
        let mut conn = self.pool.get().await.unwrap();
        let id = diesel::sql_query(
            "WITH j AS (INSERT INTO scheduler_jobs (name, task_name, cron_expression, max_attempts) \
                        VALUES ($1,$2,$3,$5) RETURNING id) \
             INSERT INTO scheduler_job_cursors (job_id, next_run_at) SELECT id, $4 FROM j \
             RETURNING job_id AS id",
        )
        .bind::<diesel::sql_types::Text, _>(name)
        .bind::<diesel::sql_types::Text, _>(task_name)
        .bind::<diesel::sql_types::Text, _>(cron)
        .bind::<diesel::sql_types::Timestamptz, _>(next_run_at)
        .bind::<diesel::sql_types::Integer, _>(max_attempts)
        .get_result::<IdRow>(&mut conn)
        .await
        .unwrap()
        .id;
        if is_paused {
            diesel::sql_query("INSERT INTO scheduler_job_pauses (job_id) VALUES ($1)")
                .bind::<diesel::sql_types::Uuid, _>(id)
                .execute(&mut conn)
                .await
                .unwrap();
        }
        id
    }

    /// Overwrite a job's `job_args` with JSONB text serde cannot read (`{"x":1e500}`).
    pub async fn make_job_args_unreadable(&self, job_id: Uuid) {
        let mut conn = self.pool.get().await.unwrap();
        diesel::sql_query(
            "UPDATE scheduler_jobs SET job_args = '{\"x\":1e500}'::jsonb WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(job_id)
        .execute(&mut conn)
        .await
        .unwrap();
    }

    pub async fn job_next_run_at(&self, job_id: Uuid) -> DateTime<Utc> {
        let mut conn = self.pool.get().await.unwrap();
        diesel::sql_query("SELECT next_run_at FROM scheduler_job_cursors WHERE job_id = $1")
            .bind::<diesel::sql_types::Uuid, _>(job_id)
            .get_result::<TsRow>(&mut conn)
            .await
            .unwrap()
            .next_run_at
    }

    pub async fn is_paused(&self, job_id: Uuid) -> bool {
        let mut conn = self.pool.get().await.unwrap();
        diesel::sql_query(
            "SELECT EXISTS (SELECT 1 FROM scheduler_job_pauses WHERE job_id = $1) AS flag",
        )
        .bind::<diesel::sql_types::Uuid, _>(job_id)
        .get_result::<BoolRow>(&mut conn)
        .await
        .unwrap()
        .flag
    }

    /// Overwrite a job's stored cron text, as direct SQL can.
    pub async fn set_cron(&self, job_id: Uuid, cron: &str) {
        let mut conn = self.pool.get().await.unwrap();
        diesel::sql_query("UPDATE scheduler_jobs SET cron_expression = $1 WHERE id = $2")
            .bind::<diesel::sql_types::Text, _>(cron)
            .bind::<diesel::sql_types::Uuid, _>(job_id)
            .execute(&mut conn)
            .await
            .unwrap();
    }

    /// The materializer's diagnostic for a rejected job, or `None` if it is not rejected.
    pub async fn rejection(&self, job_id: Uuid) -> Option<String> {
        let mut conn = self.pool.get().await.unwrap();
        diesel::sql_query("SELECT diagnostic FROM scheduler_job_rejections WHERE job_id = $1")
            .bind::<diesel::sql_types::Uuid, _>(job_id)
            .get_results::<DiagnosticRow>(&mut conn)
            .await
            .unwrap()
            .pop()
            .map(|r| r.diagnostic)
    }

    /// Ids of the `queue_tasks` materialized for a job, oldest occurrence first.
    pub async fn task_ids(&self, job_id: Uuid) -> Vec<i64> {
        let mut conn = self.pool.get().await.unwrap();
        diesel::sql_query("SELECT id AS n FROM queue_tasks WHERE task_key LIKE $1 ORDER BY due_at")
            .bind::<diesel::sql_types::Text, _>(format!("schedule:{job_id}:%"))
            .get_results::<CountRow>(&mut conn)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.n)
            .collect()
    }

    /// Poll `task_ids` until at least one task has materialized for `job_id`, or
    /// panic if none appears within `timeout`.
    pub async fn task_id_eventually(&self, job_id: Uuid, timeout: std::time::Duration) -> i64 {
        let start = std::time::Instant::now();
        loop {
            if let Some(id) = self.task_ids(job_id).await.into_iter().next() {
                return id;
            }
            assert!(start.elapsed() < timeout, "no task materialized in time");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// Poll until backend `pid` is blocked waiting on a lock, so a concurrency test
    /// deterministically exercises the contended insert before the holder commits.
    /// Panics on timeout (the backend never blocked).
    pub async fn wait_until_lock_blocked(&self, pid: i32) {
        let step = std::time::Duration::from_millis(20);
        let timeout = std::time::Duration::from_secs(20);
        let mut waited = std::time::Duration::ZERO;
        let mut conn = self.pool.get().await.expect("poll conn");
        loop {
            let n = diesel::sql_query(
                "SELECT count(*) AS n FROM pg_stat_activity \
                 WHERE pid = $1 AND wait_event_type = 'Lock'",
            )
            .bind::<diesel::sql_types::Integer, _>(pid)
            .get_result::<CountRow>(&mut conn)
            .await
            .expect("pg_stat_activity")
            .n;
            if n >= 1 {
                return;
            }
            assert!(waited < timeout, "backend {pid} never blocked on a lock");
            tokio::time::sleep(step).await;
            waited += step;
        }
    }

    /// A `FOR UPDATE NOWAIT` probe: `true` when it took the row lock.
    async fn task_lock_is_free(&self, id: i64) -> bool {
        let mut probe = self.pool.get().await.expect("probe conn");
        diesel::sql_query(format!(
            "SELECT 1 AS n FROM queue_tasks WHERE id = {id} FOR UPDATE NOWAIT"
        ))
        .execute(&mut probe)
        .await
        .is_ok()
    }

    /// Poll until `id`'s row lock is free, bounded to 20 s including pool acquisition and SQL.
    pub async fn wait_until_task_lock_free(&self, id: i64) {
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                if self.task_lock_is_free(id).await {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("task row lock was not released within 20 s");
    }

    /// Wait until backend `pid` is blocked on some lock, then check that `id`'s row lock is taken.
    /// Probing before then could take the lock itself, and a `SKIP LOCKED` statement that ran
    /// meanwhile would skip the row and never hold it.
    pub async fn wait_until_task_lock_held(&self, pid: i32, id: i64) {
        self.wait_until_lock_blocked(pid).await;
        assert!(
            !self.task_lock_is_free(id).await,
            "backend {pid} is blocked without holding task {id}'s row lock"
        );
    }

    /// Poll until the server no longer lists `pid` in `pg_stat_activity`, bounded to 20 s.
    pub async fn wait_until_backend_gone(&self, pid: i32) {
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                let alive = self
                    .scalar(&format!(
                        "SELECT count(*) AS n FROM pg_stat_activity WHERE pid = {pid}"
                    ))
                    .await;
                if alive == 0 {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("replay backend was still alive after 20 s");
    }

    /// Poll until `name`/`status` has `want` tasks, bounded to 20 s.
    pub async fn wait_until_task_count(&self, name: &str, status: &str, want: i64) {
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                let n = self
                    .scalar(&format!(
                        "SELECT count(*) AS n FROM queue_tasks \
                         WHERE task_name = '{name}' AND status = '{status}'"
                    ))
                    .await;
                if n == want {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("expected task count not reached within 20 s");
    }
}

#[derive(diesel::QueryableByName)]
struct IdRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: Uuid,
}
#[derive(diesel::QueryableByName)]
struct TsRow {
    #[diesel(sql_type = diesel::sql_types::Timestamptz)]
    next_run_at: DateTime<Utc>,
}
#[derive(diesel::QueryableByName)]
struct BoolRow {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    flag: bool,
}

#[derive(diesel::QueryableByName)]
struct DiagnosticRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    diagnostic: String,
}

#[derive(diesel::QueryableByName)]
struct PidRow {
    #[diesel(sql_type = diesel::sql_types::Integer)]
    pid: i32,
}

#[derive(diesel::QueryableByName)]
struct CountRow {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    n: i64,
}

/// The Postgres backend PID serving `conn` (so a test can watch it in pg_stat_activity).
pub async fn backend_pid(conn: &mut AsyncPgConnection) -> i32 {
    diesel::sql_query("SELECT pg_backend_pid() AS pid")
        .get_result::<PidRow>(conn)
        .await
        .expect("pg_backend_pid")
        .pid
}

#[derive(diesel::QueryableByName)]
struct ClaimedTokenRow {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::BigInt>)]
    id: Option<i64>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::BigInt>)]
    lock_token: Option<i64>,
}

/// Claim the next due `task_name` task of the default queue in `conn`'s open transaction, with
/// the production statement; returns its id and lock token. `store::claim` rejects a
/// transaction, because its lease must not outlive a rollback. This returns no lease, so a test
/// can hold a claim uncommitted to build an interleaving.
pub async fn claim_in_transaction(
    conn: &mut AsyncPgConnection,
    task_name: &str,
    lease: std::time::Duration,
) -> (i64, i64) {
    let row = diesel::sql_query(pg_task_scheduler::store::CLAIM)
        .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(vec![task_name])
        .bind::<diesel::sql_types::BigInt, _>(1_i64)
        .bind::<diesel::sql_types::Text, _>(pg_task_scheduler::WorkerId::generate())
        .bind::<diesel::sql_types::Interval, _>(
            diesel::pg::data_types::PgInterval::from_microseconds(
                i64::try_from(lease.as_micros()).unwrap(),
            ),
        )
        .bind::<diesel::sql_types::Text, _>("default")
        .get_result::<ClaimedTokenRow>(conn)
        .await
        .expect("claim statement");
    (
        row.id.expect("a claimable task"),
        row.lock_token.expect("a claimed row has a token"),
    )
}

/// Claim the next due `task_name` task in `conn`'s open transaction and fail it permanently with
/// `error`: the rows `store::claim` then `store::fail_permanently` would write.
pub async fn claim_and_fail_in_transaction(
    conn: &mut AsyncPgConnection,
    task_name: &str,
    error: &str,
) {
    let (id, token) =
        claim_in_transaction(conn, task_name, std::time::Duration::from_secs(60)).await;
    let n = diesel::sql_query(
        "WITH failed AS ( \
             UPDATE queue_tasks SET status = 'dead', locked_by = NULL, locked_until = NULL, \
                 completed_at = statement_timestamp(), updated_at = statement_timestamp() \
             WHERE id = $1 AND lock_token = $2 RETURNING id \
         ), errors AS ( \
             INSERT INTO queue_task_errors (task_id, last_error) SELECT id, $3 FROM failed \
         ) \
         UPDATE queue_task_attempts SET finished_at = statement_timestamp(), outcome = 'dead', \
             error = $3 WHERE task_id = $1 AND lock_token = $2 AND finished_at IS NULL",
    )
    .bind::<diesel::sql_types::BigInt, _>(id)
    .bind::<diesel::sql_types::BigInt, _>(token)
    .bind::<diesel::sql_types::Text, _>(error)
    .execute(conn)
    .await
    .expect("fail statement");
    assert_eq!(n, 1, "the claimed attempt was not closed");
}

impl TestDb {
    /// Force a running task's lease into the past.
    pub async fn expire_lease(&self, id: pg_task_scheduler::TaskId) {
        let mut conn = self.pool.get().await.unwrap();
        diesel::sql_query(
            "UPDATE queue_tasks SET locked_until = clock_timestamp() - interval '1 second' \
             WHERE id = $1 AND status = 'running'",
        )
        .bind::<diesel::sql_types::BigInt, _>(id)
        .execute(&mut conn)
        .await
        .unwrap();
    }
}

/// How the attempt closed, as its stored outcome; `None` while it is open.
pub fn outcome(a: &pg_task_scheduler::Attempt) -> Option<&'static str> {
    use pg_task_scheduler::AttemptClose;
    use pg_task_scheduler::AttemptState;
    use pg_task_scheduler::FailureOutcome;

    match &a.state {
        AttemptState::Open => None,
        AttemptState::Closed { close, .. } => Some(match close {
            AttemptClose::Done => "done",
            AttemptClose::Released => "released",
            AttemptClose::Failed { outcome, .. } => match outcome {
                FailureOutcome::Retry => "retry",
                FailureOutcome::Dead => "dead",
                FailureOutcome::LeaseExpired => "lease_expired",
                FailureOutcome::Cancelled => "cancelled",
            },
        }),
    }
}

/// The recorded failure message; `None` while open or for a close without a failure.
pub fn error_of(a: &pg_task_scheduler::Attempt) -> Option<&str> {
    use pg_task_scheduler::AttemptClose;
    use pg_task_scheduler::AttemptState;

    match &a.state {
        AttemptState::Closed {
            close: AttemptClose::Failed { error, .. },
            ..
        } => Some(error),
        AttemptState::Open | AttemptState::Closed { .. } => None,
    }
}
