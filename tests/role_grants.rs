//! Runs the queue as the PostgreSQL roles documented in README.md's "Database roles".
//!
//! The SQL is read from the README at run time, so the recipe and these tests cannot drift. Set
//! `PGTS_README` to a scratch copy to prove that a missing grant fails.

mod common;

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use common::TestDb;
use common::url_for_role;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::pooled_connection::deadpool::Pool;
use pg_task_scheduler::CommandKey;
use pg_task_scheduler::EnqueueOptions;
use pg_task_scheduler::Enqueued;
use pg_task_scheduler::HealthStatus;
use pg_task_scheduler::OutboxCommand;
use pg_task_scheduler::QueueName;
use pg_task_scheduler::Retention;
use pg_task_scheduler::Scheduler;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::Task;
use pg_task_scheduler::TaskError;
use pg_task_scheduler::TaskKey;
use pg_task_scheduler::TaskName;
use pg_task_scheduler::Topic;
use pg_task_scheduler::WorkerId;
use pg_task_scheduler::enqueue;
use pg_task_scheduler::store;
use serde_json::json;
use tokio_util::sync::CancellationToken;

const MIGRATOR: &str = "task_migrator";
const PRODUCER: &str = "task_producer";
const WORKER: &str = "task_worker";
const RELAY: &str = "task_relay";
const SCHEMA: &str = "task_queue";
/// The roles a running application uses.
const RUNTIME: [&str; 3] = [PRODUCER, WORKER, RELAY];

fn readme() -> String {
    let path = std::env::var("PGTS_README")
        .unwrap_or_else(|_| concat!(env!("CARGO_MANIFEST_DIR"), "/README.md").to_owned());
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path}: {e}"))
}

/// The contents of each `lang` fence under `heading`, up to the next `## ` heading.
fn fences(markdown: &str, heading: &str, lang: &str) -> Vec<String> {
    let (_, rest) = markdown
        .split_once(&format!("\n{heading}\n"))
        .unwrap_or_else(|| panic!("README has no `{heading}` section"));
    let section = rest.split("\n## ").next().unwrap();
    section
        .split(&format!("\n```{lang}\n"))
        .skip(1)
        .map(|s| s.split_once("\n```").expect("closed fence").0.to_owned())
        .collect()
}

/// One installation of the recipe, under role and schema names of its own: roles belong to the
/// whole cluster, so parallel tests would share the documented ones.
struct Install {
    suffix: String,
    /// The schema through the tests' own superuser.
    db: TestDb,
}

impl Install {
    fn name(&self, documented: &str) -> String {
        format!("{documented}_{}", self.suffix)
    }

    /// The recipe's SQL with this installation's names and password.
    fn render(&self, sql: &str) -> String {
        let mut sql = sql.replace("'...'", &format!("'{}'", self.suffix));
        for name in [MIGRATOR, PRODUCER, WORKER, RELAY, SCHEMA] {
            sql = sql.replace(name, &self.name(name));
        }
        // It runs as a superuser: every statement must act on this installation only.
        for statement in sql.split(';').filter(|s| !s.trim().is_empty()) {
            assert!(
                statement.contains(&self.suffix),
                "shared state: {statement}"
            );
        }
        sql
    }

    /// The URL of `role`. It carries no `search_path`: the recipe sets the role's.
    fn url(&self, role: &str) -> String {
        url_for_role(&common::database_url(), &self.name(role), &self.suffix)
    }

    async fn connect(&self, role: &str) -> AsyncPgConnection {
        AsyncPgConnection::establish(&self.url(role)).await.unwrap()
    }

    fn pool(&self, role: &str) -> Pool<AsyncPgConnection> {
        let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(self.url(role));
        Pool::builder(manager).build().unwrap()
    }

    /// Follow the README: a superuser runs the first block; the migrator installs the schema,
    /// then runs the grants, and the `cron` grants when the feature is on.
    async fn setup(&self) {
        let blocks = fences(&readme(), "## Database roles", "sql");
        let [roles, grants, cron] = &blocks[..] else {
            panic!("expected the roles, the grants and the cron grants: {blocks:?}");
        };
        let mut superuser = AsyncPgConnection::establish(&common::database_url())
            .await
            .unwrap();
        superuser.batch_execute(&self.render(roles)).await.unwrap();

        let mut migrator = self.connect(MIGRATOR).await;
        let mut sql = vec![
            include_str!("../migrations/0001_create_queue_tables/up.sql").to_owned(),
            include_str!("../migrations/0003_admin/up.sql").to_owned(),
        ];
        if cfg!(feature = "cron") {
            sql.push(include_str!("../migrations/0002_create_schedule_tables/up.sql").to_owned());
        }
        // PUBLIC can execute functions by default; without that, the recipe's grants must do.
        sql.push(
            "REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA task_queue FROM PUBLIC"
                .replace(SCHEMA, &self.name(SCHEMA)),
        );
        sql.push(self.render(grants));
        if cfg!(feature = "cron") {
            sql.push(self.render(cron));
        }
        for statements in sql {
            migrator.batch_execute(&statements).await.unwrap();
        }
    }

    async fn scalar(&self, sql: &str) -> i64 {
        self.db.scalar(sql).await
    }

    /// Wait until the count query `sql` returns `expected`.
    async fn until(&self, sql: &str, expected: i64) {
        let started = std::time::Instant::now();
        loop {
            let n = self.scalar(sql).await;
            if n == expected {
                return;
            }
            assert!(
                started.elapsed() < Duration::from_secs(20),
                "{n}, not {expected}: {sql}"
            );
            tokio::time::sleep(ms(20)).await;
        }
    }

    /// Run `sql` as `role` and return the error it must fail with.
    async fn denied(&self, role: &str, sql: &str) {
        let mut conn = self.connect(role).await;
        let error = conn.batch_execute(sql).await.expect_err(sql).to_string();
        assert_denied(&error, &format!("{role}: {sql}"));
    }
}

fn assert_denied(error: &str, what: &str) {
    assert!(
        error.contains("permission denied") || error.contains("must be owner"),
        "{what}: {error}"
    );
}

/// Run `test` on a fresh installation, and drop its schema and roles whatever happens.
async fn with_roles<F>(test: impl FnOnce(Arc<Install>) -> F + Send + 'static)
where
    F: Future<Output = ()> + Send + 'static,
{
    let suffix = uuid::Uuid::new_v4().simple().to_string()[..12].to_owned();
    let install = Arc::new(Install {
        db: TestDb::on_schema(format!("{SCHEMA}_{suffix}")),
        suffix,
    });
    let shared = install.clone();
    let outcome = tokio::spawn(async move {
        shared.setup().await;
        test(shared).await;
    })
    .await;

    let mut superuser = AsyncPgConnection::establish(&common::database_url())
        .await
        .unwrap();
    let names = [MIGRATOR, PRODUCER, WORKER, RELAY].map(|role| install.name(role));
    superuser
        .batch_execute(&format!(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename IN ('{}')",
            names.join("', '")
        ))
        .await
        .unwrap();
    install.db.cleanup().await;
    let dropped = superuser
        .batch_execute(&format!("DROP ROLE IF EXISTS {}", names.join(", ")))
        .await;
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic.into_panic());
    }
    dropped.unwrap();
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

struct SendTask;
impl Task for SendTask {
    const NAME: &'static str = "send";
    type Args = serde_json::Value;
}

struct Flaky;
impl Task for Flaky {
    const NAME: &'static str = "flaky";
    type Args = serde_json::Value;
}

fn key(key: &str) -> TaskKey {
    TaskKey::try_from(key).unwrap()
}

/// The producer enqueues, the worker runs and maintains the queue, and the relay publishes, each
/// as its own role and each finding the schema through its role's `search_path`.
#[tokio::test]
async fn each_role_does_its_own_work() {
    with_roles(|roles| async move {
        // The producer, inside a transaction of its own and on a repeat of the same key.
        let mut producer = roles.connect(PRODUCER).await;
        let first = producer
            .transaction::<_, SchedulerError, _>(async |c| {
                enqueue::<SendTask>(c, key("send"), json!({"n": 1}), EnqueueOptions::immediate()).await
            })
            .await
            .unwrap();
        assert!(matches!(first, Enqueued::Inserted { .. }), "{first:?}");
        let again = enqueue::<SendTask>(
            &mut producer,
            key("send"),
            json!({"n": 1}),
            EnqueueOptions::immediate(),
        )
        .await
        .unwrap();
        assert!(matches!(again, Enqueued::Existing { .. }), "{again:?}");
        enqueue::<Flaky>(
            &mut producer,
            key("flaky"),
            json!({}),
            EnqueueOptions::immediate(),
        )
        .await
        .unwrap();

        // Work for the reaper and for retention: a lost task, and old finished rows.
        for insert in [
            "INSERT INTO queue_tasks (task_key, task_name, status, attempts, locked_by, locked_until) \
             VALUES ('lost', 'nobody', 'running', 1, 'gone', now() - interval '1 minute')",
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             SELECT 'old-' || s, 'nobody', s, now() - interval '60 days' \
             FROM unnest(ARRAY['done', 'dead', 'cancelled']) s",
        ] {
            roles.db.install(&common::with_payloads(insert)).await;
        }
        roles
            .db
            .install(&common::with_outbox(
                "INSERT INTO queue_outbox (task_id, command_key, created_at) \
                 VALUES (1000000, 'old', now() - interval '60 days')",
                false,
            ))
            .await;

        #[cfg(feature = "cron")]
        let job = {
            use pg_task_scheduler::jobs;
            use pg_task_scheduler::JobLifecycle;
            let spec = |name, lifecycle| {
                jobs::CreateJob::for_task::<SendTask>(
                    pg_task_scheduler::ScheduleName::try_from(name).unwrap(),
                    pg_task_scheduler::CronExpression::parse(common::YEARLY).unwrap(),
                    pg_task_scheduler::MaxAttempts::try_from(3).unwrap(),
                    lifecycle,
                    json!({"n": 2}),
                )
                .unwrap()
            };
            let mut worker = roles.connect(WORKER).await;
            let nightly = || spec("nightly", JobLifecycle::Active);
            let job = jobs::ensure_job(&mut worker, nightly()).await.unwrap();
            // A second deploy rewrites the same schedule.
            jobs::ensure_job(&mut worker, nightly()).await.unwrap();
            let paused = spec("paused", JobLifecycle::Paused);
            jobs::ensure_job(&mut worker, paused).await.unwrap();
            roles
                .db
                .install("UPDATE scheduler_job_cursors SET next_run_at = now() - interval '1 minute'")
                .await;
            // A stored cron that cannot run is rejected, which writes the rejection row.
            roles
                .db
                .insert_job("broken", "0 0 31 2 *", chrono::Utc::now())
                .await;
            job.id.0
        };

        let pool = roles.pool(WORKER);
        let handler_pool = pool.clone();
        let scheduler = Scheduler::builder(pool.clone())
            .label("box-1")
            .lease_duration(ms(900))
            .heartbeat_interval(ms(100))
            .base_retry_delay(ms(10))
            .retry_jitter(ms(1))
            .reaper_interval(ms(50))
            .registry_interval(ms(100))
            .retention(Retention::default())
            .register_task::<SendTask, _, _>(move |ctx, _args| {
                let pool = handler_pool.clone();
                async move {
                    // Outlives the lease: only heartbeats keep it.
                    tokio::time::sleep(ms(1200)).await;
                    let command = OutboxCommand {
                        command_key: CommandKey::try_from(format!("c:{}", ctx.lease.task_id().0))
                            .unwrap(),
                        topic: Topic::try_from("orders").unwrap(),
                        payload: json!({}),
                    };
                    let mut conn = pool.get().await.unwrap();
                    conn.transaction::<_, SchedulerError, _>(async |c| {
                        store::lock_owned(c, &ctx.lease).await?;
                        store::complete_with_outbox(c, &ctx.lease, &command).await
                    })
                    .await
                    .map_err(TaskError::retry)
                }
            })
            .unwrap()
            .register_task::<Flaky, _, _>(|_ctx, _args| async {
                Err(TaskError::retry("boom"))
            })
            .unwrap()
            .build()
            .unwrap();
        let mut health = scheduler.health();
        let cancel = CancellationToken::new();
        let run = tokio::spawn(scheduler.run_until_shutdown(cancel.clone()));

        let status = |key: &str, status: &str| {
            format!(
                "SELECT count(*) AS n FROM queue_tasks \
                 WHERE task_key = '{key}' AND status = '{status}'"
            )
        };
        roles.until(&status("send", "done"), 1).await;
        roles.until(&status("flaky", "dead"), 1).await;
        roles
            .until(
                "SELECT count(*) AS n FROM queue_task_attempts a JOIN queue_tasks t ON t.id = a.task_id \
                 WHERE t.task_key = 'lost' AND a.outcome = 'lease_expired'",
                1,
            )
            .await;
        roles
            .until(
                "SELECT (SELECT count(*) FROM queue_tasks WHERE task_key LIKE 'old-%') \
                      + (SELECT count(*) FROM queue_outbox WHERE command_key = 'old') AS n",
                0,
            )
            .await;
        roles
            .until(
                "SELECT count(*) AS n FROM queue_workers JOIN queue_worker_queue_finishes USING (worker_id) \
                 JOIN queue_worker_labels USING (worker_id) WHERE label = 'box-1'",
                1,
            )
            .await;
        #[cfg(feature = "cron")]
        {
            roles
                .until(
                    &format!(
                        "SELECT count(*) AS n FROM queue_tasks \
                         WHERE task_key LIKE 'schedule:{job}:%' AND status = 'done'"
                    ),
                    1,
                )
                .await;
            roles
                .until("SELECT count(*) AS n FROM scheduler_job_rejections", 1)
                .await;
        }
        // Every loop has reported, and none was refused anything.
        let healthy = tokio::time::timeout(
            Duration::from_secs(20),
            health.wait_for(|h| h.status == HealthStatus::Healthy),
        )
        .await
        .expect("health never became healthy")
        .unwrap()
        .clone();
        assert_eq!(healthy.last_error, None);

        // What an operator's monitoring reads.
        let mut worker = roles.connect(WORKER).await;
        store::queue_stats(&mut worker).await.unwrap();

        // The delete of a clean shutdown, on a row of its own: the worker's is best-effort.
        let gone = store::WorkerRegistration {
            worker_id: WorkerId::try_from("gone").unwrap(),
            label: None,
            status: store::WorkerStatus::Stopping,
            last_error: None,
            queues: vec![],
            task_names: vec![],
            lost_after: Duration::from_secs(60),
        };
        store::upsert_worker(&mut worker, &gone).await.unwrap();
        store::remove_worker(&mut worker, &gone.worker_id)
            .await
            .unwrap();
        roles
            .until(
                "SELECT count(*) AS n FROM queue_workers WHERE worker_id = 'gone'",
                0,
            )
            .await;

        cancel.cancel();
        run.await.unwrap();
        let stopped = std::time::Instant::now();
        loop {
            let left = store::workers(&mut worker).await.unwrap();
            if !left.iter().any(store::WorkerView::serves) {
                break;
            }
            assert!(
                stopped.elapsed() < Duration::from_secs(20),
                "the stopped worker still serves its queues: {left:?}"
            );
            tokio::time::sleep(ms(20)).await;
        }

        // The relay runs the README's own statements.
        let statements = fences(&readme(), "### Transactional outbox", "sql");
        let [poll, publish] = &statements[..] else {
            panic!("expected the poll and the delete: {statements:?}");
        };
        let pending = roles
            .scalar("SELECT count(*) AS n FROM queue_outbox_pending")
            .await;
        assert_eq!(pending, if cfg!(feature = "cron") { 2 } else { 1 });
        let mut relay = roles.connect(RELAY).await;
        relay
            .transaction::<_, diesel::result::Error, _>(async |c| {
                let ids: Vec<i64> = diesel::sql_query(poll)
                    .bind::<diesel::sql_types::BigInt, _>(10)
                    .get_results::<Command>(c)
                    .await?
                    .into_iter()
                    .map(|c| c.id)
                    .collect();
                assert_eq!(ids.len() as i64, pending);
                diesel::sql_query(publish)
                    .bind::<diesel::sql_types::Array<diesel::sql_types::BigInt>, _>(ids)
                    .execute(c)
                    .await
            })
            .await
            .unwrap();
        roles
            .until("SELECT count(*) AS n FROM queue_outbox_pending", 0)
            .await;
        pool.close();
    })
    .await;
}

#[derive(diesel::QueryableByName)]
struct Command {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    id: i64,
}

#[tokio::test]
async fn runtime_roles_cannot_alter_the_schema() {
    with_roles(|roles| async move {
        for role in RUNTIME {
            for sql in [
                "CREATE TABLE extra (id INT)",
                "ALTER TABLE queue_tasks ADD COLUMN extra INT",
                "ALTER TABLE queue_tasks DISABLE TRIGGER ALL",
                "DROP TABLE queue_outbox_pending",
                "DROP INDEX queue_tasks_claim_idx",
                "TRUNCATE queue_outbox_pending",
                "CREATE OR REPLACE FUNCTION queue_is_identifier(s TEXT) RETURNS BOOLEAN \
                 LANGUAGE sql IMMUTABLE AS 'SELECT true'",
                // The installation's identity, which every lease carries.
                "UPDATE queue_installation SET id = gen_random_uuid()",
            ] {
                roles.denied(role, sql).await;
            }
        }
    })
    .await;
}

/// A producer can add a task and nothing else: not through the crate's transitions, even with a
/// genuine lease, and not through SQL of its own.
#[tokio::test]
async fn a_producer_cannot_perform_worker_transitions() {
    with_roles(|roles| async move {
        let mut producer = roles.connect(PRODUCER).await;
        for k in ["a", "b"] {
            enqueue::<SendTask>(&mut producer, key(k), json!({}), EnqueueOptions::immediate())
                .await
                .unwrap();
        }
        let claim = async |conn: &mut AsyncPgConnection| {
            store::claim(
                conn,
                &WorkerId::generate(),
                &QueueName::default(),
                &[TaskName::try_from(SendTask::NAME).unwrap()],
                std::num::NonZeroU32::MIN,
                common::lease(Duration::from_secs(60)),
            )
            .await
        };
        let mut worker = roles.connect(WORKER).await;
        let lease = claim(&mut worker).await.unwrap().ready.pop().unwrap().lease;

        let refused = [
            ("claim", claim(&mut producer).await.map(|_| ())),
            (
                "heartbeat",
                store::heartbeat(
                    &mut producer,
                    &lease,
                    common::lease(Duration::from_secs(60)),
                )
                .await
                .map(|_| ()),
            ),
            ("complete", store::complete(&mut producer, &lease).await),
            (
                "retry",
                store::retry(&mut producer, &lease, "no", ms(1)).await.map(|_| ()),
            ),
            ("release", store::release(&mut producer, &lease).await),
            (
                "cancel",
                store::cancel(&mut producer, lease.task_id(), &common::op(), &common::why())
                    .await
                    .map(|_| ()),
            ),
        ];
        for (what, result) in refused {
            assert_denied(&result.expect_err(what).to_string(), what);
        }
        for sql in [
            "UPDATE queue_tasks SET status = 'done', completed_at = now()",
            "DELETE FROM queue_tasks",
            // Enqueue's columns only: a new row cannot start finished, running or fenced.
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             VALUES ('forged', 'send', 'done', now())",
            "INSERT INTO queue_tasks (task_key, task_name, lock_token) VALUES ('forged', 'send', 9)",
            "UPDATE queue_task_payloads SET payload = '{}'",
            "INSERT INTO queue_task_attempts (task_id, attempt_no, lock_token, worker_id) \
             VALUES (1, 1, 1, 'w')",
            "INSERT INTO queue_outbox (task_id, command_key) VALUES (1, 'forged')",
        ] {
            roles.denied(PRODUCER, sql).await;
        }
        // The genuine lease was untouched by any of it.
        store::complete(&mut worker, &lease).await.unwrap();
    })
    .await;
}
