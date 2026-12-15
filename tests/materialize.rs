#![cfg(feature = "cron")]
mod common;
use chrono::DateTime;
use chrono::Duration;
use chrono::SecondsFormat;
use chrono::SubsecRound;
use chrono::Utc;
use common::TestDb;
use common::YEARLY;
use pg_task_scheduler::CronExpression;
use pg_task_scheduler::JobId;
use pg_task_scheduler::JobLifecycle;
use pg_task_scheduler::MaxAttempts;
use pg_task_scheduler::QueueName;
use pg_task_scheduler::ScheduleName;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::TaskId;
use pg_task_scheduler::TaskName;
use pg_task_scheduler::TaskPayload;
use pg_task_scheduler::jobs::CreateJob;
use pg_task_scheduler::jobs::ScheduleUpdate;
use pg_task_scheduler::jobs::{self};
use pg_task_scheduler::store;

fn occurrence_key(job: impl std::fmt::Display, at: DateTime<Utc>) -> String {
    format!(
        "schedule:{job}:{}",
        at.to_rfc3339_opts(SecondsFormat::Micros, true)
    )
}

#[tokio::test]
async fn materializes_missed_slot_and_advances() {
    let db = TestDb::new().await;
    let past = Utc::now() - Duration::minutes(5);
    let job = db.insert_job("j", YEARLY, past).await;
    let mut conn = db.pool.get().await.unwrap();

    let old_next_run_at = db.job_next_run_at(job).await;
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    let runs = db.task_ids(job).await;
    assert_eq!(runs.len(), 1);
    let task = store::task(&mut conn, TaskId(runs[0]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_key.as_str(), occurrence_key(job, old_next_run_at));
    assert_eq!(task.task_name.as_str(), "j");
    assert_eq!(task.due_at, old_next_run_at);
    assert_eq!(task.payload, TaskPayload::Json(serde_json::json!({})));
    assert_eq!(task.max_attempts.get(), 3);
    assert!(db.job_next_run_at(job).await > Utc::now());
    // second pass: next_run_at now future → nothing
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 0);
    assert_eq!(db.task_ids(job).await.len(), 1);
    db.cleanup().await;
}

#[tokio::test]
async fn advancing_the_cursor_leaves_the_definition_unchanged() {
    let db = TestDb::new().await;
    let id = JobId(
        db.insert_job("j", YEARLY, Utc::now() - Duration::minutes(5))
            .await,
    );
    let mut conn = db.pool.get().await.unwrap();
    let before = jobs::get(&mut conn, id).await.unwrap().unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    let after = jobs::get(&mut conn, id).await.unwrap().unwrap();
    assert!(after.next_run_at > before.next_run_at, "cursor advanced");
    assert_eq!(after.updated_at, before.updated_at);
    db.cleanup().await;
}

/// A reschedule that commits after the due scan's snapshot, but before the scan locks the job,
/// writes only the cursor, so locking the job rechecks nothing. The materializer re-reads the
/// cursor once it holds the job: it neither materializes the stale slot nor overwrites the pin.
#[tokio::test]
async fn a_cursor_moved_during_the_due_scan_is_kept() {
    use diesel_async::SimpleAsyncConnection;
    let db = TestDb::new().await;
    let job = db
        .insert_job("moved", "*/5 * * * *", Utc::now() - Duration::minutes(1))
        .await;
    let mut gate = db.pool.get().await.unwrap();
    gate.batch_execute("SELECT pg_advisory_lock(6363)")
        .await
        .unwrap();
    // The scanner's unqualified statement_timestamp() waits for the gate: inside the due scan,
    // after its snapshot and before it locks a row.
    let mut scanner = db.pool.get().await.unwrap();
    scanner
        .batch_execute(&format!(
            "CREATE FUNCTION statement_timestamp() RETURNS timestamptz LANGUAGE plpgsql AS $$ \
             BEGIN PERFORM pg_catalog.pg_advisory_xact_lock_shared(6363); \
             RETURN pg_catalog.statement_timestamp(); END $$; \
             SET search_path TO \"{}\", pg_catalog",
            db.schema
        ))
        .await
        .unwrap();
    let pid = common::backend_pid(&mut scanner).await;
    let scan = tokio::spawn(async move {
        let n = store::materialize_due_jobs(&mut scanner).await;
        (scanner, n)
    });
    db.wait_until_lock_blocked(pid).await;

    let pinned = (Utc::now() + Duration::hours(6)).trunc_subsecs(6);
    let mut conn = db.pool.get().await.unwrap();
    jobs::reschedule(&mut conn, JobId(job), ScheduleUpdate::SetNextRunAt(pinned))
        .await
        .unwrap()
        .expect("job exists");
    gate.batch_execute("SELECT pg_advisory_unlock(6363)")
        .await
        .unwrap();

    let (_scanner, n) = scan.await.unwrap();
    assert_eq!(n.unwrap(), 0);
    assert!(db.task_ids(job).await.is_empty());
    assert_eq!(db.job_next_run_at(job).await, pinned);
    db.cleanup().await;
}

#[tokio::test]
async fn skips_not_due_and_paused() {
    let db = TestDb::new().await;
    let future = Utc::now() + Duration::hours(1);
    db.insert_job("future", YEARLY, future).await;
    let paused = db
        .insert_job_full(
            "paused",
            "paused",
            YEARLY,
            Utc::now() - Duration::minutes(1),
            3,
            true,
        )
        .await;
    let mut conn = db.pool.get().await.unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 0);
    assert!(db.task_ids(paused).await.is_empty());
    db.cleanup().await;
}

#[tokio::test]
async fn rejects_job_with_unparseable_cron() {
    // Corrupt the stored cron directly, then materialize: the job is rejected, not advanced.
    let db = TestDb::new().await;
    let job = db
        .insert_job("bad", YEARLY, Utc::now() - Duration::minutes(1))
        .await;
    db.set_cron(job, "garbage").await;
    let before = db.job_next_run_at(job).await;
    let mut conn = db.pool.get().await.unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 0);
    assert!(!db.is_paused(job).await, "a rejection is not a pause");
    let diagnostic = db.rejection(job).await.expect("bad cron rejects the job");
    assert!(!diagnostic.trim().is_empty());
    assert_eq!(db.job_next_run_at(job).await, before);
    assert!(db.task_ids(job).await.is_empty());
    db.cleanup().await;
}

#[tokio::test]
async fn a_rejected_job_is_skipped_until_ensure_job_rewrites_it() {
    let db = TestDb::new().await;
    let job = db
        .insert_job("fix", YEARLY, Utc::now() - Duration::minutes(1))
        .await;
    db.set_cron(job, "garbage").await;
    let mut conn = db.pool.get().await.unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 0);
    assert!(db.rejection(job).await.is_some());
    // Still due, but rejected: skipped, and the rejection stays.
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 0);
    assert!(db.rejection(job).await.is_some());

    let spec = CreateJob::new(
        ScheduleName::try_from("fix").unwrap(),
        TaskName::try_from("fix").unwrap(),
        CronExpression::parse(YEARLY).unwrap(),
        MaxAttempts::try_from(3).unwrap(),
        JobLifecycle::Active,
        serde_json::json!({}),
    )
    .unwrap();
    let fixed = jobs::ensure_job(&mut conn, spec).await.unwrap();
    assert_eq!(fixed.rejection, None);
    assert!(fixed.materializes());
    // ensure_job left the cursor alone, so the missed slot is still due.
    assert!(fixed.next_run_at <= Utc::now());
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    assert_eq!(db.task_ids(job).await.len(), 1);
    db.cleanup().await;
}

#[tokio::test]
async fn materialized_task_keeps_payload_and_survives_schedule_deletion() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let make_spec = |version| {
        CreateJob::new(
            ScheduleName::try_from("snapshot").unwrap(),
            TaskName::try_from("snapshot").unwrap(),
            CronExpression::parse(YEARLY).unwrap(),
            MaxAttempts::try_from(3).unwrap(),
            JobLifecycle::Active,
            serde_json::json!({ "version": version }),
        )
        .unwrap()
    };
    let job = jobs::create(&mut conn, make_spec(1)).await.unwrap();
    let due = (Utc::now() - Duration::seconds(1)).trunc_subsecs(6);
    jobs::reschedule(&mut conn, job.id, ScheduleUpdate::SetNextRunAt(due))
        .await
        .unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    jobs::ensure_job(&mut conn, make_spec(2)).await.unwrap();
    assert_eq!(
        jobs::delete(&mut conn, job.id).await.unwrap(),
        jobs::Applied::Changed
    );

    let ids = db.task_ids(job.id.0).await;
    assert_eq!(ids.len(), 1);
    let task = store::task(&mut conn, TaskId(ids[0]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        task.task_key.as_str(),
        occurrence_key(job.id.0, db_time(&due))
    );
    let TaskPayload::Json(p) = &task.payload else {
        panic!("unreadable")
    };
    assert_eq!(p["version"], 1);
    db.cleanup().await;
}

/// Postgres stores microseconds; truncate the host timestamp the same way.
fn db_time(t: &DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(t.timestamp_micros()).unwrap()
}

#[tokio::test]
async fn rematerializing_same_occurrence_creates_one_task() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let job = db
        .insert_job("again", YEARLY, Utc::now() + Duration::hours(1))
        .await;
    let t = (Utc::now() - Duration::minutes(2)).trunc_subsecs(6);
    // The second pass finds the occurrence already present and inserts nothing.
    for expected in [1, 0] {
        jobs::reschedule(
            &mut conn,
            pg_task_scheduler::JobId(job),
            ScheduleUpdate::SetNextRunAt(t),
        )
        .await
        .unwrap();
        assert_eq!(
            store::materialize_due_jobs(&mut conn).await.unwrap(),
            expected
        );
    }
    let ids = db.task_ids(job).await;
    assert_eq!(ids.len(), 1);
    let task = store::task(&mut conn, TaskId(ids[0]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_key.as_str(), occurrence_key(job, db_time(&t)));
    db.cleanup().await;
}

#[tokio::test]
async fn materialized_task_uses_the_job_queue() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let job = jobs::create(
        &mut conn,
        CreateJob::new(
            ScheduleName::try_from("bulk-job").unwrap(),
            TaskName::try_from("bulk-job").unwrap(),
            CronExpression::parse(YEARLY).unwrap(),
            MaxAttempts::try_from(3u32).unwrap(),
            JobLifecycle::Active,
            serde_json::json!({}),
        )
        .unwrap()
        .queue(QueueName::try_from("bulk").unwrap()),
    )
    .await
    .unwrap();
    {
        use diesel_async::RunQueryDsl;
        diesel::sql_query(
            "UPDATE scheduler_job_cursors SET next_run_at = now() - interval '1 minute' \
             WHERE job_id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(job.id)
        .execute(&mut conn)
        .await
        .unwrap();
    }
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    let runs = db.task_ids(job.id.0).await;
    let task = store::task(&mut conn, TaskId(runs[0]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.queue.as_str(), "bulk");
    db.cleanup().await;
}

#[derive(diesel::QueryableByName)]
struct Setting {
    #[diesel(sql_type = diesel::sql_types::Text)]
    v: String,
}

/// Each materializer transaction sets `idle_in_transaction_session_timeout` to 30 s, so one
/// cut off by shutdown is ended by the server instead of holding its schedule row lock on an
/// idle pooled connection. A trigger records the setting from inside the transaction.
#[tokio::test]
async fn materializer_transaction_ends_itself_when_left_idle() {
    use diesel_async::RunQueryDsl;
    use diesel_async::SimpleAsyncConnection;
    let db = TestDb::new().await;
    db.insert_job("j", YEARLY, Utc::now() - Duration::minutes(5))
        .await;
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(
        "CREATE TABLE seen (v text); \
         CREATE FUNCTION record_idle() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           INSERT INTO seen VALUES (current_setting('idle_in_transaction_session_timeout')); \
           RETURN NEW; END $$; \
         CREATE TRIGGER record_idle BEFORE INSERT ON queue_tasks \
           FOR EACH ROW EXECUTE FUNCTION record_idle()",
    )
    .await
    .unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    let inside = diesel::sql_query("SELECT v FROM seen")
        .get_result::<Setting>(&mut conn)
        .await
        .unwrap()
        .v;
    assert_eq!(inside, "30s");
    let after =
        diesel::sql_query("SELECT current_setting('idle_in_transaction_session_timeout') AS v")
            .get_result::<Setting>(&mut conn)
            .await
            .unwrap()
            .v;
    assert_eq!(after, "0");
    db.cleanup().await;
}

/// Nested in a caller's transaction, materialization must not leave its idle-in-transaction
/// guard on the caller's transaction.
#[tokio::test]
async fn nested_materialization_leaves_the_callers_idle_timeout_alone() {
    use diesel_async::AsyncConnection;
    use diesel_async::RunQueryDsl;
    let db = TestDb::new().await;
    db.insert_job("j", YEARLY, Utc::now() - Duration::minutes(5))
        .await;
    let mut conn = db.pool.get().await.unwrap();
    let after = conn
        .transaction::<_, SchedulerError, _>(async |c| {
            assert_eq!(store::materialize_due_jobs(c).await?, 1);
            Ok(diesel::sql_query(
                "SELECT current_setting('idle_in_transaction_session_timeout') AS v",
            )
            .get_result::<Setting>(c)
            .await?
            .v)
        })
        .await
        .unwrap();
    assert_eq!(after, "0");
    db.cleanup().await;
}

#[tokio::test]
async fn unsatisfiable_cron_rejects_its_job_and_later_jobs_still_materialize() {
    let db = TestDb::new().await;
    let past = Utc::now() - Duration::minutes(2);
    // Parses, but 31 February never occurs; only direct SQL can store it.
    let bad = db.insert_job("feb-31", "0 0 31 2 *", past).await;
    let good = db
        .insert_job("good", YEARLY, past + Duration::minutes(1))
        .await;
    let mut conn = db.pool.get().await.unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    assert!(db.rejection(bad).await.is_some());
    assert!(!db.is_paused(bad).await);
    assert!(db.task_ids(bad).await.is_empty());
    assert_eq!(db.task_ids(good).await.len(), 1);
    db.cleanup().await;
}

#[tokio::test]
async fn occurrence_runs_the_task_name_not_the_schedule_name() {
    let db = TestDb::new().await;
    let job = db
        .insert_job_full(
            "nightly",
            "report",
            YEARLY,
            Utc::now() - Duration::minutes(1),
            3,
            false,
        )
        .await;
    let mut conn = db.pool.get().await.unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    let id = db.task_ids(job).await[0];
    let t = store::task(&mut conn, TaskId(id)).await.unwrap().unwrap();
    assert_eq!(t.task_name.as_str(), "report");
    db.cleanup().await;
}

#[tokio::test]
async fn invalid_stored_queue_rejects_its_job_and_the_pass_continues() {
    use diesel_async::RunQueryDsl;
    let db = TestDb::new().await;
    let past = Utc::now() - Duration::minutes(2);
    let bad = db.insert_job("bad-queue", YEARLY, past).await;
    let good = db
        .insert_job("good", YEARLY, past + Duration::minutes(1))
        .await;
    let mut conn = db.pool.get().await.unwrap();
    // Simulates a database whose CHECK was dropped by hand, which `parse_due` still covers.
    db.drop_constraint("scheduler_jobs", "scheduler_jobs_queue_identifier")
        .await;
    diesel::sql_query("UPDATE scheduler_jobs SET queue = '' WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(bad)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    assert!(db.rejection(bad).await.is_some());
    assert!(!db.is_paused(bad).await);
    assert_eq!(db.task_ids(good).await.len(), 1);
    db.cleanup().await;
}

#[tokio::test]
async fn job_args_that_serde_cannot_parse_are_copied_into_the_task() {
    use diesel_async::RunQueryDsl;
    let db = TestDb::new().await;
    let job = db
        .insert_job("huge", YEARLY, Utc::now() - Duration::minutes(1))
        .await;
    let mut conn = db.pool.get().await.unwrap();
    // Valid JSONB, but outside f64: serde_json cannot parse it.
    diesel::sql_query(r#"UPDATE scheduler_jobs SET job_args = '{"x":1e500}' WHERE id = $1"#)
        .bind::<diesel::sql_types::Uuid, _>(job)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    let ids = db.task_ids(job).await;
    assert_eq!(ids.len(), 1);
    let payload =
        diesel::sql_query("SELECT payload::text AS v FROM queue_task_payloads WHERE task_id = $1")
            .bind::<diesel::sql_types::BigInt, _>(ids[0])
            .get_result::<Setting>(&mut conn)
            .await
            .unwrap()
            .v;
    let args = diesel::sql_query("SELECT job_args::text AS v FROM scheduler_jobs WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(job)
        .get_result::<Setting>(&mut conn)
        .await
        .unwrap()
        .v;
    assert_eq!(payload, args);
    assert!(!db.is_paused(job).await);
    db.cleanup().await;
}

#[derive(diesel::QueryableByName)]
struct DefaultIsolation {
    #[diesel(sql_type = diesel::sql_types::Text)]
    default_transaction_isolation: String,
}

/// Each job transaction begins at READ COMMITTED itself, so a REPEATABLE READ session default
/// neither breaks the pause recheck nor turns into a configuration error. A trigger records the
/// isolation from inside the transaction.
#[tokio::test]
async fn materialize_runs_read_committed_under_a_repeatable_read_session() {
    use diesel_async::RunQueryDsl;
    use diesel_async::SimpleAsyncConnection;
    let db = TestDb::new().await;
    db.insert_job("j", YEARLY, Utc::now() - Duration::minutes(1))
        .await;
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(
        "CREATE TABLE seen (v text); \
         CREATE FUNCTION record_isolation() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           INSERT INTO seen VALUES (current_setting('transaction_isolation')); \
           RETURN NEW; END $$; \
         CREATE TRIGGER record_isolation BEFORE INSERT ON queue_tasks \
           FOR EACH ROW EXECUTE FUNCTION record_isolation(); \
         SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    )
    .await
    .unwrap();
    assert_eq!(store::materialize_due_jobs(&mut conn).await.unwrap(), 1);
    let inside = diesel::sql_query("SELECT v FROM seen")
        .get_result::<Setting>(&mut conn)
        .await
        .unwrap()
        .v;
    assert_eq!(inside, "read committed");
    let level = diesel::sql_query("SHOW default_transaction_isolation")
        .get_result::<DefaultIsolation>(&mut conn)
        .await
        .unwrap()
        .default_transaction_isolation;
    assert_eq!(level, "repeatable read");
    db.cleanup().await;
}

/// The `BEGIN` goes through diesel-async's transaction manager, which does not see one sent with
/// `batch_execute`. Inside such an untracked block our own `BEGIN ... READ COMMITTED` would
/// switch it to READ COMMITTED (or fail, once it has run a query), never run at REPEATABLE READ.
#[tokio::test]
async fn materialize_inside_a_repeatable_read_transaction_is_a_config_error() {
    use diesel_async::AnsiTransactionManager;
    use diesel_async::TransactionManager;
    let db = TestDb::new().await;
    let job = db
        .insert_job("j", YEARLY, Utc::now() - Duration::minutes(1))
        .await;
    let mut conn = db.pool.get().await.unwrap();
    AnsiTransactionManager::begin_transaction_sql(
        &mut *conn,
        "BEGIN ISOLATION LEVEL REPEATABLE READ",
    )
    .await
    .unwrap();
    let r = store::materialize_due_jobs(&mut conn).await;
    assert!(matches!(r, Err(SchedulerError::Config(_))), "{r:?}");
    AnsiTransactionManager::rollback_transaction(&mut *conn)
        .await
        .unwrap();
    assert!(db.task_ids(job).await.is_empty());
    db.cleanup().await;
}

/// Inside a READ COMMITTED transaction each job runs in a savepoint of it.
#[tokio::test]
async fn materialize_inside_a_read_committed_transaction_runs() {
    let db = TestDb::new().await;
    db.insert_job("j", YEARLY, Utc::now() - Duration::minutes(1))
        .await;
    let mut conn = db.pool.get().await.unwrap();
    let n = conn
        .build_transaction()
        .read_committed()
        .run(async |c| store::materialize_due_jobs(c).await)
        .await
        .unwrap();
    assert_eq!(n, 1);
    db.cleanup().await;
}
