mod common;

use common::TestDb;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use pg_task_scheduler::store;

#[derive(diesel::QueryableByName)]
struct PlanLine {
    #[diesel(sql_type = diesel::sql_types::Text)]
    #[diesel(column_name = "QUERY PLAN")]
    line: String,
}

#[tokio::test]
async fn claim_uses_claim_index() {
    use diesel::pg::data_types::PgInterval;
    use diesel::sql_types::Array;
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Interval;
    use diesel::sql_types::Text;

    let db = production_shaped_db().await;
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute("ANALYZE queue_task_payloads")
        .await
        .unwrap();
    let plan = diesel::sql_query(format!("EXPLAIN {}", store::CLAIM))
        .bind::<Array<Text>, _>(vec!["name1".to_owned()])
        .bind::<BigInt, _>(16_i64)
        .bind::<Text, _>("worker")
        .bind::<Interval, _>(PgInterval::new(0, 0, 30_000_000))
        .bind::<Text, _>("q1")
        .get_results::<PlanLine>(&mut conn)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.line)
        .collect::<Vec<_>>()
        .join("\n");
    let candidate = plan.split("CTE claimed").next().unwrap();
    assert!(
        candidate.contains("queue_tasks_claim_idx")
            && plan.contains("Index Scan using queue_task_payloads_pkey")
            && !plan.contains("Seq Scan on queue_task_payloads"),
        "unexpected query plan:\n{plan}"
    );
    db.cleanup().await;
}

#[tokio::test]
async fn next_due_in_uses_due_index() {
    // The query below mirrors `next_due_in` in src/store/claim.rs; keep them in step.
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute("SET enable_seqscan = off")
        .await
        .unwrap();
    let plan = diesel::sql_query(
        "EXPLAIN SELECT min(next.due_at) - now() AS wait \
         FROM (SELECT queue FROM unnest('{default,bulk}'::text[]) AS u(queue) \
               WHERE NOT EXISTS (SELECT 1 FROM queue_pauses p WHERE p.queue = u.queue)) AS q \
         CROSS JOIN LATERAL ( \
             SELECT min(due_at) AS due_at FROM queue_tasks \
             WHERE status = 'queued' AND queue = q.queue \
               AND attempts < max_attempts AND task_name = ANY('{email}') \
         ) AS next",
    )
    .get_results::<PlanLine>(&mut conn)
    .await
    .unwrap()
    .into_iter()
    .map(|row| row.line)
    .collect::<Vec<_>>()
    .join("\n");
    // Each queue's probe is a Limit over an index scan whose Index Cond fixes `queue`;
    // `queue` as a mere Filter (or `= ANY`) would scan every queued row of the queues.
    let lines: Vec<&str> = plan.lines().collect();
    let scan = lines
        .iter()
        .position(|l| l.contains("Index Scan using queue_tasks_due_idx"));
    assert!(
        !plan.contains("Seq Scan")
            && scan.is_some_and(|i| {
                i > 0
                    && lines[i - 1].contains("Limit")
                    && lines[i + 1].contains("Index Cond:")
                    && lines[i + 1].contains("(queue = ")
            }),
        "unexpected query plan:\n{plan}"
    );
    db.cleanup().await;
}

/// Both outbox cleanup forms take their `LIMIT` window straight off
/// `queue_outbox_created_idx`, for custom and generic plans. The resume form keeps its cursor
/// tuple comparison in the index condition even as a generic plan.
#[tokio::test]
async fn outbox_cleanup_uses_bounded_index_scan() {
    let db = TestDb::new().await;
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(&format!(
            "{}; {}; ANALYZE queue_outbox; ANALYZE queue_outbox_pending",
            common::with_outbox(
                "INSERT INTO queue_outbox (task_id, command_key, created_at) \
                 SELECT g, 'p' || g, now() - interval '9 days' - g * interval '1 second' \
                 FROM generate_series(1, 5000) AS g",
                true,
            ),
            common::with_outbox(
                "INSERT INTO queue_outbox (task_id, command_key, created_at) \
                 SELECT g, 'q' || g, now() - interval '8 days' FROM generate_series(5001, 5050) AS g",
                false,
            ),
        ))
        .await
        .unwrap();
    let cursor = "now() - interval '9 days' - interval '4000 seconds'";
    for (sql, args, resume) in [
        (store::CLEANUP_OUTBOX, "interval '7 days', 1000", false),
        (
            store::CLEANUP_OUTBOX_AFTER,
            &format!("interval '7 days', 1000, {cursor}, 4000"),
            true,
        ),
    ] {
        let [custom, generic] = custom_and_generic_plans(&db, sql, args).await;
        for plan in [custom, generic] {
            let lines: Vec<&str> = plan.lines().collect();
            let limit = lines.iter().position(|l| l.contains("Limit"));
            let scan = lines
                .iter()
                .position(|l| l.contains("using queue_outbox_created_idx"));
            let cond = scan.and_then(|s| lines.iter().skip(s).find(|l| l.contains("Index Cond:")));
            assert!(
                !plan.contains("Seq Scan on queue_outbox")
                    && !plan.contains("Seq Scan on queue_outbox_pending")
                    && plan.contains("queue_outbox_pending_pkey")
                    && limit.is_some_and(|i| scan.is_some_and(|s| i < s))
                    && cond
                        .is_some_and(|c| c.contains("created_at") && (!resume || c.contains("id"))),
                "unbounded or cursor-free outbox cleanup plan:\n{plan}"
            );
        }
    }
    db.cleanup().await;
}

#[tokio::test]
async fn relay_poll_reads_the_pending_key() {
    use diesel::sql_types::BigInt;

    const POLL: &str = "SELECT o.id, o.command_key, t.topic, p.payload \
         FROM queue_outbox_pending q JOIN queue_outbox o ON o.id = q.outbox_id \
         JOIN queue_outbox_topics t ON t.outbox_id = o.id \
         JOIN queue_outbox_payloads p ON p.outbox_id = o.id \
         ORDER BY q.outbox_id LIMIT $1 FOR UPDATE OF q SKIP LOCKED";

    let db = production_shaped_db().await;
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(&format!(
        "{}; \
         INSERT INTO queue_outbox_pending (outbox_id) \
         SELECT id FROM queue_outbox WHERE id % 100 = 0; \
         ANALYZE queue_outbox, queue_outbox_topics, queue_outbox_payloads, queue_outbox_pending",
        common::with_outbox(
            "INSERT INTO queue_outbox (task_id, command_key) \
             SELECT g, 'command' || g FROM generate_series(1, 20000) g",
            false,
        ),
    ))
    .await
    .unwrap();
    let plan = diesel::sql_query(format!("EXPLAIN {POLL}"))
        .bind::<BigInt, _>(100_i64)
        .get_results::<PlanLine>(&mut conn)
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.line)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan.contains("queue_outbox_pending_pkey")
            && !plan.contains("Seq Scan on queue_outbox_pending"),
        "unexpected query plan:\n{plan}"
    );
    db.cleanup().await;
}

/// Cancelled-task cleanup reaches eligible rows through an index condition on `completed_at`.
#[tokio::test]
async fn cleanup_cancelled_uses_terminal_index() {
    use diesel::pg::data_types::PgInterval;
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Interval;
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute("SET enable_seqscan = off")
        .await
        .unwrap();
    let plan = diesel::sql_query(format!(
        "EXPLAIN {}",
        pg_task_scheduler::store::CLEANUP_CANCELLED
    ))
    .bind::<Interval, _>(PgInterval::new(0, 30, 0))
    .bind::<BigInt, _>(1000_i64)
    .get_results::<PlanLine>(&mut conn)
    .await
    .unwrap()
    .into_iter()
    .map(|row| row.line)
    .collect::<Vec<_>>()
    .join("\n");
    assert!(
        // `queue_tasks_failed_idx` (added with the admin UI) serves it equally well.
        (plan.contains("queue_tasks_terminal_cleanup_idx")
            || plan.contains("queue_tasks_failed_idx"))
            && plan
                .lines()
                .any(|l| l.contains("Index Cond:") && l.contains("completed_at")),
        "unexpected query plan:\n{plan}"
    );
    db.cleanup().await;
}

/// A bulk replay batch finds dead and cancelled rows by name through the failed-name index.
#[tokio::test]
async fn replay_matching_uses_failed_name_index() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    // Production-shaped history: 20,000 done rows and a 5,000-row dead tail spread over 50
    // names. Half the dead rows carry the error we replay; the rest have none, so the exact
    // filter is selective on the error table too.
    conn.batch_execute(&common::with_payloads(
        "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
         SELECT 'd' || g, 'name' || (g % 50), 'done', now() - g * interval '1 second' \
         FROM generate_series(1, 20000) g",
    ))
    .await
    .unwrap();
    conn.batch_execute(&common::with_payloads(
        "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
         SELECT 'z' || g, 'name' || (g % 50), 'dead', now() - g * interval '1 second' \
         FROM generate_series(1, 5000) g",
    ))
    .await
    .unwrap();
    conn.batch_execute(
        "INSERT INTO queue_task_errors (task_id, last_error) \
         SELECT id, 'boom' FROM queue_tasks WHERE status = 'dead' AND id % 2 = 0; \
         ANALYZE queue_tasks; ANALYZE queue_task_errors; ANALYZE queue_admin_action_tasks",
    )
    .await
    .unwrap();
    let action = store::BulkAction::Replay {
        error: store::ErrorFilter::Exact("boom".into()),
    };
    let filter = store::BulkFilter {
        task_name: pg_task_scheduler::TaskName::try_from("name2").unwrap(),
        queue: None,
    };
    let action_id = store::start_bulk(&mut conn, &action, &filter, &common::op(), &common::why())
        .await
        .unwrap();
    // $1 task_name, $2 queue, $3 error mode and $4 its text, $5 max_task_id, $6 action id,
    // $7 batch size. Every name2 dead row has an even id, so all 100 carry 'boom'.
    let args = format!("'name2', NULL, 'exact', 'boom', 100000, {action_id}, 500");
    for plan in custom_and_generic_plans(&db, store::REPLAY_BATCH, &args).await {
        assert!(
            plan.contains("queue_tasks_failed_name_idx")
                && plan.contains("queue_task_errors_pkey")
                && !plan.contains("Seq Scan on queue_tasks")
                && !plan.contains("Seq Scan on queue_task_errors"),
            "unexpected query plan:\n{plan}"
        );
    }
    let out = store::resume_bulk(&mut conn, action_id, store::BULK_BUDGET)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(out.affected, 100);
    db.cleanup().await;
}

fn browse_plan(rows: Vec<PlanLine>, index: &str) -> String {
    let plan = rows
        .into_iter()
        .map(|row| row.line)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan.contains(index)
            && !plan.contains("Seq Scan on queue_tasks")
            && !plan.contains("Seq Scan on queue_task_attempts"),
        "unexpected query plan:\n{plan}"
    );
    plan
}

async fn seqscan_off_conn(
    db: &TestDb,
) -> diesel_async::pooled_connection::deadpool::Object<diesel_async::AsyncPgConnection> {
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute("SET enable_seqscan = off")
        .await
        .unwrap();
    conn
}

#[tokio::test]
async fn queued_page_uses_claim_and_due_indexes() {
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Nullable;
    use diesel::sql_types::Text;
    use diesel::sql_types::Timestamptz;
    let db = TestDb::new().await;
    let mut conn = seqscan_off_conn(&db).await;
    // A first page (NULL) and a continuation.
    for after in [None, Some(chrono::Utc::now())] {
        let due = diesel::sql_query(format!("EXPLAIN {}", store::QUEUED_DUE))
            .bind::<Text, _>("default")
            .bind::<BigInt, _>(5_i64)
            .bind::<Nullable<Timestamptz>, _>(after)
            .bind::<BigInt, _>(7_i64)
            .bind::<BigInt, _>(51_i64)
            .get_results::<PlanLine>(&mut conn)
            .await
            .unwrap();
        browse_plan(due, "queue_tasks_claim_idx");
        let future = diesel::sql_query(format!("EXPLAIN {}", store::QUEUED_FUTURE))
            .bind::<Text, _>("default")
            .bind::<Nullable<Timestamptz>, _>(after)
            .bind::<BigInt, _>(7_i64)
            .bind::<BigInt, _>(51_i64)
            .get_results::<PlanLine>(&mut conn)
            .await
            .unwrap();
        browse_plan(future, "queue_tasks_due_idx");
    }
    db.cleanup().await;
}

#[tokio::test]
async fn running_page_uses_lease_index() {
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Nullable;
    use diesel::sql_types::Timestamptz;
    let db = TestDb::new().await;
    let mut conn = seqscan_off_conn(&db).await;
    for after in [None, Some(chrono::Utc::now())] {
        let plan = diesel::sql_query(format!("EXPLAIN {}", store::RUNNING))
            .bind::<Nullable<Timestamptz>, _>(after)
            .bind::<BigInt, _>(7_i64)
            .bind::<BigInt, _>(51_i64)
            .get_results::<PlanLine>(&mut conn)
            .await
            .unwrap();
        browse_plan(plan, "queue_tasks_expired_lease_idx");
    }
    db.cleanup().await;
}

#[tokio::test]
async fn done_page_uses_terminal_index() {
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Nullable;
    use diesel::sql_types::Timestamptz;
    let db = TestDb::new().await;
    let mut conn = seqscan_off_conn(&db).await;
    for after in [None, Some(chrono::Utc::now())] {
        let plan = diesel::sql_query(format!("EXPLAIN {}", store::DONE))
            .bind::<Nullable<Timestamptz>, _>(after)
            .bind::<BigInt, _>(7_i64)
            .bind::<BigInt, _>(51_i64)
            .get_results::<PlanLine>(&mut conn)
            .await
            .unwrap();
        browse_plan(plan, "queue_tasks_terminal_cleanup_idx");
    }
    db.cleanup().await;
}

#[tokio::test]
async fn failed_page_uses_failed_index() {
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Nullable;
    use diesel::sql_types::Text;
    use diesel::sql_types::Timestamptz;
    let db = TestDb::new().await;
    let mut conn = seqscan_off_conn(&db).await;
    for after in [None, Some(chrono::Utc::now())] {
        let plan = diesel::sql_query(format!("EXPLAIN {}", store::FAILED))
            .bind::<Text, _>("dead")
            .bind::<Text, _>("exact")
            .bind::<Nullable<Text>, _>(Some("boom"))
            .bind::<Nullable<Timestamptz>, _>(after)
            .bind::<BigInt, _>(7_i64)
            .bind::<BigInt, _>(51_i64)
            .get_results::<PlanLine>(&mut conn)
            .await
            .unwrap();
        browse_plan(plan, "queue_tasks_failed_idx");
    }
    db.cleanup().await;
}

#[tokio::test]
async fn failed_page_by_name_uses_failed_name_index() {
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Nullable;
    use diesel::sql_types::Text;
    use diesel::sql_types::Timestamptz;
    let db = TestDb::new().await;
    // With real statistics, the selective task_name wins over the status-only index.
    let mut setup = db.pool.get().await.unwrap();
    setup
        .batch_execute(&common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
             SELECT 'k' || g, 'name' || (g % 50), 'dead', now() - g * interval '1 second' \
             FROM generate_series(1, 5000) g",
        ))
        .await
        .unwrap();
    setup.batch_execute("ANALYZE queue_tasks").await.unwrap();
    drop(setup);
    let mut conn = seqscan_off_conn(&db).await;
    for after in [None, Some(chrono::Utc::now())] {
        let plan = diesel::sql_query(format!("EXPLAIN {}", store::FAILED_BY_NAME))
            .bind::<Text, _>("dead")
            .bind::<Text, _>("any")
            .bind::<Nullable<Text>, _>(None::<&str>)
            .bind::<Nullable<Timestamptz>, _>(after)
            .bind::<BigInt, _>(7_i64)
            .bind::<BigInt, _>(51_i64)
            .bind::<Text, _>("email")
            .get_results::<PlanLine>(&mut conn)
            .await
            .unwrap();
        browse_plan(plan, "queue_tasks_failed_name_idx");
    }
    db.cleanup().await;
}

async fn overview_plan(
    sql: &str,
    index: &str,
    binds: impl FnOnce(
        diesel::query_builder::BoxedSqlQuery<'_, diesel::pg::Pg, diesel::query_builder::SqlQuery>,
    ) -> diesel::query_builder::BoxedSqlQuery<
        '_,
        diesel::pg::Pg,
        diesel::query_builder::SqlQuery,
    >,
) {
    let db = TestDb::new().await;
    let mut conn = seqscan_off_conn(&db).await;
    let rows = binds(diesel::sql_query(format!("EXPLAIN {sql}")).into_boxed())
        .get_results::<PlanLine>(&mut conn)
        .await
        .unwrap();
    browse_plan(rows, index);
    db.cleanup().await;
}

#[tokio::test]
async fn overview_distinct_queues_skip_scan_uses_due_index() {
    // The planner prefers the smaller queued-by-(queue, due_at) index to the claim index; both
    // lead with `queue` among queued rows. EXPLAIN omits the recursive step's subplan, so
    // only the anchor scan is asserted here.
    overview_plan(store::OVERVIEW_QUEUES, "queue_tasks_due_idx", |q| q).await;
}

#[tokio::test]
async fn overview_due_count_uses_due_index() {
    use diesel::sql_types::Array;
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Text;
    overview_plan(store::OVERVIEW_COUNTS, "queue_tasks_due_idx", |q| {
        q.bind::<Array<Text>, _>(vec!["default"])
            .bind::<BigInt, _>(10_000_i64)
    })
    .await;
}

#[tokio::test]
async fn overview_done_window_uses_terminal_index() {
    use diesel::pg::data_types::PgInterval;
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Interval;
    overview_plan(
        store::OVERVIEW_DONE,
        "queue_tasks_terminal_cleanup_idx",
        |q| {
            q.bind::<Interval, _>(PgInterval::from_microseconds(3_600_000_000))
                .bind::<BigInt, _>(10_000_i64)
        },
    )
    .await;
}

#[tokio::test]
async fn overview_dead_window_uses_failed_index() {
    use diesel::pg::data_types::PgInterval;
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Interval;
    overview_plan(store::OVERVIEW_DEAD, "queue_tasks_failed_idx", |q| {
        q.bind::<Interval, _>(PgInterval::from_microseconds(3_600_000_000))
            .bind::<BigInt, _>(10_000_i64)
    })
    .await;
}

#[tokio::test]
async fn overview_failed_attempts_use_started_index() {
    use diesel::pg::data_types::PgInterval;
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Interval;
    overview_plan(
        store::OVERVIEW_FAILED_ATTEMPTS,
        "queue_task_attempts_started_idx",
        |q| {
            q.bind::<Interval, _>(PgInterval::from_microseconds(3_600_000_000))
                .bind::<BigInt, _>(10_000_i64)
        },
    )
    .await;
}

#[tokio::test]
async fn overview_running_uses_lease_index() {
    overview_plan(
        store::OVERVIEW_RUNNING,
        "queue_tasks_expired_lease_idx",
        |q| q,
    )
    .await;
}

#[tokio::test]
async fn overview_dead_groups_use_failed_index() {
    use diesel::pg::data_types::PgInterval;
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Interval;
    overview_plan(store::DEAD_GROUPS, "queue_tasks_failed_idx", |q| {
        q.bind::<Interval, _>(PgInterval::from_microseconds(3_600_000_000))
            .bind::<BigInt, _>(10_000_i64)
    })
    .await;
}

#[tokio::test]
async fn overview_no_handler_probe_is_a_limited_due_index_scan() {
    use diesel::sql_types::Array;
    use diesel::sql_types::BigInt;
    use diesel::sql_types::Text;
    let db = TestDb::new().await;
    let mut conn = seqscan_off_conn(&db).await;
    let rows = diesel::sql_query(format!("EXPLAIN {}", store::NO_HANDLER))
        .bind::<Array<Text>, _>(vec!["default"])
        .bind::<BigInt, _>(100_i64)
        .get_results::<PlanLine>(&mut conn)
        .await
        .unwrap();
    let plan = browse_plan(rows, "queue_tasks_due_idx");
    // The Limit sits directly on the index scan: no Sort over the queue's due rows. (Sorting
    // the at most `probe` limited rows to de-duplicate names is fine, so look at the child.)
    let lines: Vec<&str> = plan.lines().collect();
    let limit = lines
        .iter()
        .position(|l| l.contains("Limit"))
        .expect("Limit");
    assert!(
        lines[limit + 1].contains("Index"),
        "Limit not directly over the index scan:\n{plan}"
    );
    db.cleanup().await;
}

/// A table shaped like production: mostly done history, a small live backlog spread over
/// queues and names, and some dead rows. ANALYZEd, so the planner's choice is its real one,
/// not an artefact of an empty table or `enable_seqscan = off`.
async fn production_shaped_db() -> TestDb {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    for insert in [
        "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
         SELECT 'x' || g, 'name' || (g % 50), 'done', now() - g * interval '1 second' \
         FROM generate_series(1, 20000) g",
        "INSERT INTO queue_tasks (task_key, task_name, queue) \
         SELECT 'q' || g, 'name' || (g % 50), 'q' || (g % 5) FROM generate_series(1, 200) g",
        "INSERT INTO queue_tasks (task_key, task_name, status, attempts, locked_by, locked_until) \
         SELECT 'r' || g, 'name' || (g % 50), 'running', 1, 'w', now() + interval '1 minute' \
         FROM generate_series(1, 20) g",
        "INSERT INTO queue_tasks (task_key, task_name, status, completed_at) \
         SELECT 'z' || g, 'name' || (g % 50), 'dead', now() - g * interval '1 second' \
         FROM generate_series(1, 1000) g",
    ] {
        conn.batch_execute(&common::with_payloads(insert))
            .await
            .unwrap();
    }
    conn.batch_execute(
        "INSERT INTO queue_task_errors (task_id, last_error) \
         SELECT id, 'boom' FROM queue_tasks WHERE task_key LIKE 'z%'; \
         ANALYZE queue_tasks",
    )
    .await
    .unwrap();
    db
}

/// The custom and the generic plan of the shipped `sql`, prepared and executed with `args`.
/// A statement run repeatedly on one connection (a bulk loop, the cached prepared statements
/// of diesel-async) can switch to its generic plan, so both must avoid a seq scan.
async fn custom_and_generic_plans(db: &TestDb, sql: &str, args: &str) -> [String; 2] {
    plans(db, "EXPLAIN", sql, args).await
}

/// As [`custom_and_generic_plans`], under this `EXPLAIN` command.
async fn plans(db: &TestDb, explain: &str, sql: &str, args: &str) -> [String; 2] {
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(&format!("PREPARE probe AS {sql}"))
        .await
        .unwrap();
    let mut plans = Vec::new();
    for mode in ["force_custom_plan", "force_generic_plan"] {
        conn.batch_execute(&format!("SET plan_cache_mode = {mode}"))
            .await
            .unwrap();
        // `EXECUTE probe()` is a syntax error: a statement without parameters takes no list.
        let params = if args.is_empty() {
            String::new()
        } else {
            format!("({args})")
        };
        let rows = diesel::sql_query(format!("{explain} EXECUTE probe{params}"))
            .get_results::<PlanLine>(&mut conn)
            .await
            .unwrap();
        plans.push(
            rows.into_iter()
                .map(|r| r.line)
                .collect::<Vec<_>>()
                .join("\n"),
        );
    }
    conn.batch_execute("DEALLOCATE probe; RESET plan_cache_mode")
        .await
        .unwrap();
    plans.try_into().unwrap()
}

/// Queued and running rows through their partial indexes, never the retained history.
fn assert_live_rows_only(plans: [String; 2]) {
    for plan in plans {
        assert!(
            plan.contains("queue_tasks_due_idx")
                && plan.contains("queue_tasks_expired_lease_idx")
                && !plan.contains("Seq Scan on queue_tasks"),
            "unexpected query plan:\n{plan}"
        );
    }
}

#[tokio::test]
async fn bulk_cancel_batch_reads_only_live_rows() {
    let db = production_shaped_db().await;
    // $1 task_name, $2 queue, $3 max_task_id, $4 action id, $5 batch size.
    let plans =
        custom_and_generic_plans(&db, store::CANCEL_BATCH, "'name1', NULL, 100000, 1, 500").await;
    assert_live_rows_only(plans);
    db.cleanup().await;
}

#[tokio::test]
async fn count_cancellable_reads_only_live_rows() {
    let db = production_shaped_db().await;
    let plans =
        custom_and_generic_plans(&db, store::COUNT_CANCELLABLE, "'name1', NULL, 10000").await;
    assert_live_rows_only(plans);
    db.cleanup().await;
}

/// With only live leases, the reaper bounds its lease-index scan by `locked_until` instead of
/// reading every running row and filtering it.
#[tokio::test]
async fn reaper_with_only_live_leases_bounds_the_lease_index() {
    let db = production_shaped_db().await;
    // $1 batch size, $2 crash-retry delay.
    for plan in custom_and_generic_plans(&db, store::REAP, "100, interval '0'").await {
        assert!(
            plan.contains("queue_tasks_expired_lease_idx")
                && plan
                    .lines()
                    .any(|l| l.contains("Index Cond:") && l.contains("locked_until")),
            "unexpected query plan:\n{plan}"
        );
    }
    db.cleanup().await;
}

/// The due-schedule scan reaches due cursors through an index condition on `next_run_at`, so
/// schedules due later are never read.
#[cfg(feature = "cron")]
#[tokio::test]
async fn due_schedule_scan_reads_the_cursor_index() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    // 2,000 schedules, 10 of them due; ANALYZEd, so the plan is the planner's real choice.
    conn.batch_execute(
        "WITH j AS (INSERT INTO scheduler_jobs (name, task_name, cron_expression) \
                    SELECT 'j' || g, 't', '*/5 * * * *' FROM generate_series(1, 2000) g \
                    RETURNING id, name) \
         INSERT INTO scheduler_job_cursors (job_id, next_run_at) \
         SELECT id, now() + (substr(name, 2)::int - 10) * interval '1 minute' FROM j; \
         ANALYZE scheduler_jobs, scheduler_job_cursors",
    )
    .await
    .unwrap();
    drop(conn);
    for plan in custom_and_generic_plans(&db, store::SELECT_DUE, "").await {
        assert!(
            plan.contains("scheduler_job_cursors_due_idx")
                && plan
                    .lines()
                    .any(|l| l.contains("Index Cond:") && l.contains("next_run_at"))
                && !plan.contains("Seq Scan on scheduler_job"),
            "unexpected query plan:\n{plan}"
        );
    }
    db.cleanup().await;
}

fn assert_index_no_seq_scan(plans: [String; 2], index: &str) {
    for plan in plans {
        assert!(
            plan.contains(index) && !plan.contains("Seq Scan on queue_tasks"),
            "unexpected query plan:\n{plan}"
        );
    }
}

#[tokio::test]
async fn count_replayable_uses_failed_name_index() {
    let db = production_shaped_db().await;
    // $1 task_name, $2 queue, $3 error mode, $4 error text, $5 cap.
    for args in [
        "'name1', NULL, 'any', NULL, 10000",
        "'name1', NULL, 'exact', 'boom', 10000",
    ] {
        let plans = custom_and_generic_plans(&db, store::COUNT_REPLAYABLE, args).await;
        assert_index_no_seq_scan(plans, "queue_tasks_failed_name_idx");
    }
    db.cleanup().await;
}

// `status = $1` alone can't prove a generic plan's `$1` lies inside the partial index's
// predicate; the literal `status IN (...)` must carry it.
#[tokio::test]
async fn failed_page_generic_plan_uses_failed_index() {
    let db = production_shaped_db().await;
    // $1 status, $2 error mode, $3 error text, $4 completed_at, $5 id, $6 limit: a first page,
    // a continuation.
    for args in [
        "'dead', 'any', NULL, NULL, 0, 51",
        "'dead', 'missing', NULL, now() - interval '500 seconds', 500, 51",
    ] {
        let plans = custom_and_generic_plans(&db, store::FAILED, args).await;
        assert_index_no_seq_scan(plans, "queue_tasks_failed_idx");
    }
    db.cleanup().await;
}

#[tokio::test]
async fn failed_page_by_name_generic_plan_uses_failed_name_index() {
    let db = production_shaped_db().await;
    // As FAILED, plus $7 task_name.
    for args in [
        "'dead', 'any', NULL, NULL, 0, 51, 'name1'",
        "'dead', 'exact', 'boom', now() - interval '500 seconds', 500, 51, 'name1'",
    ] {
        let plans = custom_and_generic_plans(&db, store::FAILED_BY_NAME, args).await;
        assert_index_no_seq_scan(plans, "queue_tasks_failed_name_idx");
    }
    db.cleanup().await;
}

/// A page of a task's history reads a page of index entries, however long the history is: no plan
/// node yields more than both branches' `limit` rows, and none reads rows to throw them away.
#[tokio::test]
async fn task_history_pages_read_one_page_of_a_long_history() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(&common::long_history(20_000))
        .await
        .unwrap();
    // An audit log is mostly other tasks' actions, here all newer than this history.
    conn.batch_execute(
        "INSERT INTO queue_admin_actions (action, task_id, task_name, queue, operator, reason) \
         SELECT 'replay', 2 + g, 'send', 'default', 'ops', 'why' FROM generate_series(1, 40000) g; \
         WITH a AS (INSERT INTO queue_admin_actions \
             (action, task_name, queue, max_task_id, error_filter, operator, reason) \
             VALUES ('replay', 'send', 'default', 50000, 'any', 'ops', 'why') RETURNING id) \
         INSERT INTO queue_admin_action_tasks (action_id, action, task_id) \
         SELECT id, 'replay', 2 + g FROM a, generate_series(1, 40000) g; \
         ANALYZE queue_task_attempts; ANALYZE queue_admin_actions; \
         ANALYZE queue_admin_action_tasks",
    )
    .await
    .unwrap();
    drop(conn);
    let explain = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)";
    // $1 task, $2 lock_token, $3 limit; $1 count cap, $2 task, $3 action id, $4 limit. The task
    // with the long history, and one with a single action deep in the log.
    let max = i64::MAX;
    for (sql, args) in [
        (store::ATTEMPTS_PAGE, format!("1, {max}, 51")),
        (store::ATTEMPTS_PAGE, "1, 10000, 51".to_owned()),
        (store::TASK_ACTIONS_PAGE, format!("10000, 1, {max}, 51")),
        (store::TASK_ACTIONS_PAGE, "10000, 1, 10000, 51".to_owned()),
        (store::TASK_ACTIONS_PAGE, format!("10000, 2, {max}, 51")),
    ] {
        for plan in plans(&db, explain, sql, &args).await {
            // "... (actual rows=51 loops=1)"; PostgreSQL 18 prints "rows=51.00".
            let rows = plan.lines().filter_map(|line| {
                let n = line.split_once("actual rows=")?.1.split(' ').next()?;
                Some(n.parse::<f64>().unwrap())
            });
            assert!(
                rows.clone().count() > 0
                    && rows.clone().all(|n| n <= 102.0)
                    && !plan.contains("Rows Removed by Filter"),
                "unbounded query plan for {args}:\n{plan}"
            );
        }
    }
    db.cleanup().await;
}

#[derive(diesel::QueryableByName)]
struct IndexDef {
    #[diesel(sql_type = diesel::sql_types::Text)]
    def: String,
}

/// Closing an attempt sets `finished_at`, `outcome` and `error`. An index whose key, INCLUDE
/// list or predicate names one of them makes every close a non-HOT update that writes every
/// attempts index, so completions would tax the hot path (docs/AdminUI.md §3.12).
#[tokio::test]
async fn attempt_close_stays_hot_eligible() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let defs = diesel::sql_query(
        "SELECT pg_get_indexdef(indexrelid) AS def FROM pg_index \
         WHERE indrelid = 'queue_task_attempts'::regclass",
    )
    .get_results::<IndexDef>(&mut conn)
    .await
    .unwrap();
    // The primary key and queue_task_attempts_started_idx.
    assert_eq!(
        defs.len(),
        2,
        "{:?}",
        defs.iter().map(|d| &d.def).collect::<Vec<_>>()
    );
    for IndexDef { def } in defs {
        // Everything after the index and table names: method, key, INCLUDE, predicate.
        let (_, body) = def.split_once(" USING ").unwrap();
        for column in ["finished_at", "outcome", "error"] {
            assert!(!body.contains(column), "{def} references {column}");
        }
    }
    db.cleanup().await;
}
