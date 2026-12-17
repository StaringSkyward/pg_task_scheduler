#[path = "../../tests/common/mod.rs"]
mod common;
use std::time::Duration;

use axum::Extension;
use axum::Router;
use axum::body::Body;
use axum::http::Request;
use axum::http::StatusCode;
use axum::http::header;
use common::TestDb;
use diesel_async::AsyncPgConnection;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::deadpool::Pool;
use pg_task_scheduler::store;
use pg_task_scheduler_admin::AdminConfig;
use pg_task_scheduler_admin::Operator;
use pg_task_scheduler_admin::router;
use tower::ServiceExt;

async fn sql(db: &TestDb, stmt: &str) {
    let mut conn = db.pool.get().await.unwrap();
    conn.batch_execute(stmt).await.unwrap();
}

fn app(db: &TestDb) -> Router {
    app_as(db, "ops")
}

fn app_as(db: &TestDb, operator: &str) -> Router {
    router(db.pool.clone(), AdminConfig::default())
        .layer(Extension(Operator::new(operator.into()).unwrap()))
}

struct Res {
    status: StatusCode,
    location: String,
    body: String,
}

async fn send(app: Router, req: Request<Body>) -> Res {
    let res = app.oneshot(req).await.unwrap();
    let status = res.status();
    let location = res
        .headers()
        .get(header::LOCATION)
        .map(|v| v.to_str().unwrap().to_owned())
        .unwrap_or_default();
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    Res {
        status,
        location,
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}

async fn get(app: Router, uri: &str) -> Res {
    send(
        app,
        Request::builder().uri(uri).body(Body::empty()).unwrap(),
    )
    .await
}

async fn post(app: Router, uri: &str, fields: &[(&str, &str)]) -> Res {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header(header::HOST, "admin.test")
        .header(header::ORIGIN, "http://admin.test")
        .header("sec-fetch-site", "same-origin")
        .body(Body::from(serde_urlencoded::to_string(fields).unwrap()))
        .unwrap();
    send(app, req).await
}

async fn queued(db: &TestDb, name: &str, queue: &str, key: &str) -> i64 {
    let mut conn = db.pool.get().await.unwrap();
    let id = diesel_async::RunQueryDsl::get_result::<Id>(
        diesel::sql_query(format!(
            "WITH t AS (INSERT INTO queue_tasks (task_key, task_name, queue) \
             VALUES ('{key}', '{name}', '{}') RETURNING id), p AS (\
             INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{{}}'::jsonb FROM t) \
             SELECT id AS n FROM t",
            queue.replace('\'', "''")
        )),
        &mut conn,
    )
    .await
    .unwrap();
    id.n
}

#[derive(diesel::QueryableByName)]
struct Id {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    n: i64,
}

async fn status_of(db: &TestDb, id: i64) -> String {
    let mut conn = db.pool.get().await.unwrap();
    store::task(&mut conn, pg_task_scheduler::TaskId(id))
        .await
        .unwrap()
        .unwrap()
        .state
        .status()
        .as_str()
        .to_owned()
}

#[tokio::test]
async fn cancel_and_replay_via_forms() {
    let db = TestDb::new().await;
    let id = queued(&db, "a", "default", "k1").await;
    let page = get(app(&db), &format!("/tasks/{id}")).await;
    assert!(
        page.body
            .contains(&format!("action=\"/tasks/{id}/cancel\""))
    );
    assert!(!page.body.contains("/replay\""));

    let r = post(
        app(&db),
        &format!("/tasks/{id}/cancel"),
        &[("reason", "oops")],
    )
    .await;
    assert_eq!(
        (r.status, r.location.as_str()),
        (StatusCode::SEE_OTHER, format!("/tasks/{id}").as_str())
    );
    assert_eq!(status_of(&db, id).await, "cancelled");
    let page = get(app(&db), &format!("/tasks/{id}")).await;
    assert!(
        page.body
            .contains(&format!("action=\"/tasks/{id}/replay\""))
    );

    // Cancelling again is a conflict.
    let r = post(
        app(&db),
        &format!("/tasks/{id}/cancel"),
        &[("reason", "again")],
    )
    .await;
    assert_eq!(r.status, StatusCode::CONFLICT);

    let r = post(
        app(&db),
        &format!("/tasks/{id}/replay"),
        &[("reason", "retry")],
    )
    .await;
    assert_eq!(r.status, StatusCode::SEE_OTHER);
    assert_eq!(status_of(&db, id).await, "queued");
    // Queued tasks cannot be replayed.
    let r = post(app(&db), &format!("/tasks/{id}/replay"), &[("reason", "x")]).await;
    assert_eq!(r.status, StatusCode::CONFLICT);

    let n = db
        .scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_actions a \
             WHERE a.task_id = {id} AND operator = 'ops' AND a.action IN ('cancel', 'replay')"
        ))
        .await;
    assert_eq!(n, 2);
    db.cleanup().await;
}

#[tokio::test]
async fn cancel_requires_reason() {
    let db = TestDb::new().await;
    let id = queued(&db, "a", "default", "k1").await;
    for reason in ["", "   ", "\u{a0}"] {
        let r = post(
            app(&db),
            &format!("/tasks/{id}/cancel"),
            &[("reason", reason)],
        )
        .await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST);
    }
    assert_eq!(status_of(&db, id).await, "queued");
    db.cleanup().await;
}

#[tokio::test]
async fn cancel_form_rejects_nul_and_blank_reasons_with_400() {
    let db = TestDb::new().await;
    let id = queued(&db, "a", "default", "k1").await;
    for reason in ["a\0b", "\u{3000}"] {
        let r = post(
            app(&db),
            &format!("/tasks/{id}/cancel"),
            &[("reason", reason)],
        )
        .await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{reason:?}");
    }
    assert_eq!(status_of(&db, id).await, "queued");
    db.cleanup().await;
}

/// A failed action's page never auto-reloads: reloading a POST result asks to resubmit it,
/// and resubmitting could run the action again.
#[tokio::test]
async fn failed_action_page_does_not_auto_refresh() {
    let db = TestDb::new().await;
    let id = queued(&db, "a", "default", "k1").await;
    let blank = post(app(&db), &format!("/tasks/{id}/cancel"), &[("reason", "")]).await;
    let missing = post(app(&db), "/tasks/999999/cancel", &[("reason", "r")]).await;
    for (r, want) in [
        (blank, StatusCode::BAD_REQUEST),
        (missing, StatusCode::CONFLICT),
    ] {
        assert_eq!(r.status, want);
        assert!(r.body.contains(r#"data-refresh="0""#), "{}", r.body);
    }
    db.cleanup().await;
}

#[tokio::test]
async fn cross_site_form_post_is_rejected() {
    let db = TestDb::new().await;
    let id = queued(&db, "a", "default", "k1").await;
    let req = Request::builder()
        .method("POST")
        .uri(format!("/tasks/{id}/cancel"))
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header(header::HOST, "admin.test")
        .header(header::ORIGIN, "http://evil.test")
        .body(Body::from("reason=x"))
        .unwrap();
    assert_eq!(send(app(&db), req).await.status, StatusCode::FORBIDDEN);
    assert_eq!(status_of(&db, id).await, "queued");
    db.cleanup().await;
}

#[tokio::test]
async fn pause_and_resume_queue_via_forms() {
    let db = TestDb::new().await;
    let r = post(
        app(&db),
        "/queues/pause",
        &[("queue_base64", "ZW1haWw="), ("reason", "deploy")],
    )
    .await;
    assert_eq!(
        (r.status, r.location.as_str()),
        (StatusCode::SEE_OTHER, "/overview")
    );
    let mut conn = db.pool.get().await.unwrap();
    let p = store::paused_queues(&mut conn).await.unwrap();
    assert_eq!(p.len(), 1);
    assert_eq!(
        (p[0].queue.as_str(), p[0].operator.as_str()),
        ("email", "ops")
    );
    let r = post(
        app(&db),
        "/queues/resume",
        &[("queue_base64", "ZW1haWw="), ("reason", "done")],
    )
    .await;
    assert_eq!(r.status, StatusCode::SEE_OTHER);
    assert!(store::paused_queues(&mut conn).await.unwrap().is_empty());
    let r = post(
        app(&db),
        "/queues/pause",
        &[("queue_base64", "ZW1haWw="), ("reason", "")],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    db.cleanup().await;
}

#[tokio::test]
async fn bulk_requires_typed_name() {
    let db = TestDb::new().await;
    let id = queued(&db, "a", "default", "k1").await;
    let r = post(
        app(&db),
        "/bulk",
        &[
            ("action", "cancel"),
            ("task_name_base64", "YQ=="), // "a"
            ("queue_filter", "any"),
            ("confirm_name", "b"),
            ("reason", "r"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(
        r.body.contains("Type the task name to confirm."),
        "{}",
        r.body
    );
    assert_eq!(status_of(&db, id).await, "queued");
    db.cleanup().await;
}

#[tokio::test]
async fn bulk_cancel_runs_and_offers_rerun() {
    let db = TestDb::new().await;
    for i in 0..3 {
        queued(&db, "a", "default", &format!("k{i}")).await;
    }
    queued(&db, "other", "default", "o").await;
    let c = get(app(&db), "/bulk?action=cancel&task_name=a").await;
    assert_eq!(c.status, StatusCode::OK);
    assert!(
        c.body.contains("<strong class=\"match-count\">3</strong>"),
        "{}",
        c.body
    );
    assert!(c.body.contains("name=\"confirm_name\""));
    assert!(c.body.contains("data-busy"));

    let r = post(
        app(&db),
        "/bulk",
        &[
            ("action", "cancel"),
            ("task_name_base64", "YQ=="), // "a"
            ("queue_filter", "any"),
            ("confirm_name", "a"),
            ("reason", "cleanup"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(
        r.body.contains("<p id=\"bulk-result\">3 cancelled</p>"),
        "{}",
        r.body
    );
    // A short batch offers a re-run of the same filter.
    assert!(r.body.contains("class=\"continue\""), "{}", r.body);
    assert!(r.body.contains("Run again"), "{}", r.body);
    assert!(
        r.body
            .contains("Finished, or some rows were locked by other work and skipped"),
        "{}",
        r.body
    );
    assert!(
        r.body.contains("name=\"task_name_base64\" value=\"YQ==\""),
        "{}",
        r.body
    );
    assert!(
        r.body.contains("name=\"reason\" value=\"cleanup\""),
        "{}",
        r.body
    );
    let n = db
        .scalar(
            "SELECT count(*) AS n FROM queue_tasks WHERE status = 'cancelled' AND task_name = 'a'",
        )
        .await;
    assert_eq!(n, 3);
    let n = db
        .scalar(
            "SELECT count(*) AS n FROM queue_admin_actions a \
             JOIN queue_admin_action_tasks m ON m.action_id = a.id \
             WHERE operator = 'ops' AND reason = 'cleanup'",
        )
        .await;
    assert_eq!(n, 3);

    // Replay-all from the failure-group link's confirm page.
    sql(&db, "WITH dead AS (UPDATE queue_tasks SET status = 'dead', completed_at = now(), attempts = max_attempts WHERE task_name = 'other' RETURNING id) INSERT INTO queue_task_errors (task_id, last_error) SELECT id, 'boom <b>' FROM dead").await;
    let c = get(
        app(&db),
        "/bulk?action=replay&task_name=other&error_filter=exact&error=boom+%3Cb%3E",
    )
    .await;
    assert!(
        c.body.contains("<strong class=\"match-count\">1</strong>"),
        "{}",
        c.body
    );
    // The page shows the error, and its form carries it encoded.
    assert!(c.body.contains("boom &lt;b&gt;"), "{}", c.body);
    assert!(
        c.body
            .contains("name=\"error_base64\" value=\"Ym9vbSA8Yj4=\""),
        "{}",
        c.body
    );
    assert!(
        c.body.contains("name=\"error_filter\" value=\"exact\""),
        "{}",
        c.body
    );
    // The re-run form carries the queue and error filters too.
    let r = post(
        app(&db),
        "/bulk",
        &[
            ("action", "replay"),
            ("task_name_base64", "b3RoZXI="), // "other"
            ("queue_filter", "exact"),
            ("queue_base64", "ZGVmYXVsdA=="), // "default"
            ("error_filter", "exact"),
            ("error_base64", "Ym9vbSA8Yj4="),
            ("confirm_name", "other"),
            ("reason", "again"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(
        r.body
            .contains("name=\"queue_base64\" value=\"ZGVmYXVsdA==\""),
        "{}",
        r.body
    );
    assert!(
        r.body
            .contains("name=\"error_base64\" value=\"Ym9vbSA8Yj4=\""),
        "{}",
        r.body
    );
    assert!(
        r.body.contains("name=\"error_filter\" value=\"exact\""),
        "{}",
        r.body
    );
    assert_eq!(
        db.scalar(
            "SELECT count(*) AS n FROM queue_tasks WHERE task_name = 'other' AND status = 'queued'"
        )
        .await,
        1
    );
    db.cleanup().await;
}

#[tokio::test]
async fn a_failed_bulk_run_offers_continue() {
    let db = TestDb::new().await;
    queued(&db, "a", "default", "k1").await;
    let pool = db.pool_with_options(4, "-c lock_timeout=100ms");
    let app = router(pool.clone(), AdminConfig::default())
        .layer(Extension(Operator::new("ops".into()).unwrap()));
    let mut lock = db.lock_table("queue_admin_action_tasks").await;
    let r = post(
        app.clone(),
        "/bulk",
        &[
            ("action", "cancel"),
            ("task_name_base64", "YQ=="), // "a"
            ("queue_filter", "any"),
            ("confirm_name", "a"),
            ("reason", "cleanup"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::INTERNAL_SERVER_ERROR, "{}", r.body);
    let id = db
        .scalar("SELECT max(id) AS n FROM queue_admin_actions")
        .await;
    assert!(r.body.contains("lock timeout"), "{}", r.body);
    assert!(
        r.body
            .contains("Batches before the failure stay applied. Continue resumes this action."),
        "{}",
        r.body
    );
    assert!(
        r.body
            .contains(&format!("name=\"action_id\" value=\"{id}\"")),
        "{}",
        r.body
    );
    // A failure offers the same action-id-plus-button form as a successful, budget-spent result.
    assert!(
        r.body.contains(&format!(
            "<form class=\"continue\" method=\"post\" action=\"/bulk\">\n  \
             <input type=\"hidden\" name=\"action_id\" value=\"{id}\">\n  \
             <button type=\"submit\">Continue</button>\n</form>"
        )),
        "{}",
        r.body
    );

    // The form posts through the same Origin CSRF guard as every other admin form.
    lock.batch_execute("COMMIT").await.unwrap();
    let action_id = id.to_string();
    let continued = post(app, "/bulk", &[("action_id", &action_id)]).await;
    assert_eq!(continued.status, StatusCode::OK, "{}", continued.body);
    assert!(
        continued
            .body
            .contains("<p id=\"bulk-result\">1 cancelled</p>"),
        "{}",
        continued.body
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_admin_actions")
            .await,
        1
    );
    drop(lock);
    pool.close();
    db.cleanup().await;
}

#[tokio::test]
async fn a_failed_continue_still_offers_continue() {
    let db = TestDb::new().await;
    let task = queued(&db, "a", "default", "k1").await;
    let app = app(&db);
    // Every membership insert fails, so the first POST creates the action and then fails.
    sql(
        &db,
        "CREATE FUNCTION refuse_membership() RETURNS trigger LANGUAGE plpgsql \
         AS $$ BEGIN RAISE EXCEPTION 'membership refused'; END $$; \
         CREATE TRIGGER refuse_membership BEFORE INSERT ON queue_admin_action_tasks \
         FOR EACH ROW EXECUTE FUNCTION refuse_membership()",
    )
    .await;
    let r = post(
        app.clone(),
        "/bulk",
        &[
            ("action", "cancel"),
            ("task_name_base64", "YQ=="), // "a"
            ("queue_filter", "any"),
            ("confirm_name", "a"),
            ("reason", "cleanup"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::INTERNAL_SERVER_ERROR, "{}", r.body);
    let id = db
        .scalar("SELECT max(id) AS n FROM queue_admin_actions")
        .await;
    let action_id = id.to_string();
    assert!(
        r.body
            .contains(&format!("name=\"action_id\" value=\"{id}\"")),
        "{}",
        r.body
    );

    // The failure is still active: Continue keeps the durable id and its button.
    let failed = post(app.clone(), "/bulk", &[("action_id", &action_id)]).await;
    assert_eq!(
        failed.status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "{}",
        failed.body
    );
    assert!(failed.body.contains("Bulk result"), "{}", failed.body);
    assert!(
        failed.body.contains("membership refused"),
        "{}",
        failed.body
    );
    assert!(
        failed
            .body
            .contains(&format!("name=\"action_id\" value=\"{id}\"")),
        "{}",
        failed.body
    );
    assert!(
        failed
            .body
            .contains("<button type=\"submit\">Continue</button>"),
        "{}",
        failed.body
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_actions WHERE id = {id}"
        ))
        .await,
        1
    );

    // Clearing the failure finishes the exact same action.
    sql(
        &db,
        "DROP TRIGGER refuse_membership ON queue_admin_action_tasks; \
         DROP FUNCTION refuse_membership()",
    )
    .await;
    let completed = post(app, "/bulk", &[("action_id", &action_id)]).await;
    assert_eq!(completed.status, StatusCode::OK, "{}", completed.body);
    assert!(
        completed
            .body
            .contains("<p id=\"bulk-result\">1 cancelled</p>"),
        "{}",
        completed.body
    );
    assert_eq!(status_of(&db, task).await, "cancelled");
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_admin_actions")
            .await,
        1
    );
    db.cleanup().await;
}

#[tokio::test]
async fn a_failed_continue_lookup_still_offers_continue() {
    let db = TestDb::new().await;
    let task = queued(&db, "a", "default", "k1").await;
    let pool = db.pool_with_options(4, "-c lock_timeout=100ms");
    let app = router(pool.clone(), AdminConfig::default())
        .layer(Extension(Operator::new("ops".into()).unwrap()));
    // The preliminary lookup reads this table through its membership count; the initial POST
    // also fails there, after start_bulk has committed the action row.
    let mut lock = db.lock_table("queue_admin_action_tasks").await;
    let r = post(
        app.clone(),
        "/bulk",
        &[
            ("action", "cancel"),
            ("task_name_base64", "YQ=="), // "a"
            ("queue_filter", "any"),
            ("confirm_name", "a"),
            ("reason", "cleanup"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::INTERNAL_SERVER_ERROR, "{}", r.body);
    let id = db
        .scalar("SELECT max(id) AS n FROM queue_admin_actions")
        .await;
    let action_id = id.to_string();

    // Continue fails in the lookup, before it can read the action's metadata.
    let failed = post(app.clone(), "/bulk", &[("action_id", &action_id)]).await;
    assert_eq!(
        failed.status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "{}",
        failed.body
    );
    assert!(failed.body.contains("Bulk result"), "{}", failed.body);
    assert!(
        failed
            .body
            .contains(&format!("name=\"action_id\" value=\"{id}\"")),
        "{}",
        failed.body
    );
    assert!(
        failed
            .body
            .contains("<button type=\"submit\">Continue</button>"),
        "{}",
        failed.body
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_actions WHERE id = {id}"
        ))
        .await,
        1
    );

    // Releasing the lock lets the same action finish.
    lock.batch_execute("COMMIT").await.unwrap();
    let completed = post(app, "/bulk", &[("action_id", &action_id)]).await;
    assert_eq!(completed.status, StatusCode::OK, "{}", completed.body);
    assert!(
        completed
            .body
            .contains("<p id=\"bulk-result\">1 cancelled</p>"),
        "{}",
        completed.body
    );
    assert_eq!(status_of(&db, task).await, "cancelled");
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_actions WHERE id = {id}"
        ))
        .await,
        1
    );
    drop(lock);
    pool.close();
    db.cleanup().await;
}

/// An admin over `pool` whose `statement_timeout` is 200 ms.
fn bounded_app(pool: Pool<AsyncPgConnection>) -> Router {
    let config = AdminConfig {
        statement_timeout: Duration::from_millis(200),
        ..AdminConfig::default()
    };
    router(pool, config).layer(Extension(Operator::new("ops".into()).unwrap()))
}

#[tokio::test]
async fn an_exhausted_pool_fails_within_the_bound() {
    let db = TestDb::new().await;
    let pool = db.sized_pool(1);
    let held = pool.get().await.unwrap();
    let r = tokio::time::timeout(
        Duration::from_secs(2),
        get(bounded_app(pool.clone()), "/overview"),
    )
    .await
    .expect("GET /overview waited 2 s for a connection");
    assert_eq!(r.status, StatusCode::SERVICE_UNAVAILABLE, "{}", r.body);
    drop(held);
    pool.close();
    db.cleanup().await;
}

#[tokio::test]
async fn continue_lookup_under_a_relation_lock_fails_within_the_bound() {
    let db = TestDb::new().await;
    let mut conn = db.pool.get().await.unwrap();
    let filter = store::BulkFilter {
        task_name: pg_task_scheduler::TaskName::try_from("a").unwrap(),
        queue: None,
    };
    let id = store::start_bulk(
        &mut conn,
        &store::BulkAction::Cancel,
        &filter,
        &common::op(),
        &common::why(),
    )
    .await
    .unwrap();
    drop(conn);
    let mut lock = db.lock_table("queue_admin_actions").await;

    let action_id = id.to_string();
    let failed = tokio::time::timeout(
        Duration::from_secs(2),
        post(
            bounded_app(db.pool.clone()),
            "/bulk",
            &[("action_id", &action_id)],
        ),
    )
    .await
    .expect("Continue waited 2 s on the relation lock");
    assert_eq!(
        failed.status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "{}",
        failed.body
    );
    assert!(failed.body.contains("Bulk result"), "{}", failed.body);
    assert!(
        failed
            .body
            .contains(&format!("name=\"action_id\" value=\"{id}\"")),
        "{}",
        failed.body
    );
    assert!(
        failed
            .body
            .contains("<button type=\"submit\">Continue</button>"),
        "{}",
        failed.body
    );
    lock.batch_execute("COMMIT").await.unwrap();
    drop(lock);
    db.cleanup().await;
}

/// Continue posts only the action id: the batches belong to that action, its filter, operator
/// and reason, and the audit keeps one row.
#[tokio::test]
async fn continue_resumes_the_same_action() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name) \
         SELECT 'k' || g, 'a' FROM generate_series(1, 600) g",
        ),
    )
    .await;
    let mut conn = db.pool.get().await.unwrap();
    let filter = store::BulkFilter {
        task_name: pg_task_scheduler::TaskName::try_from("a").unwrap(),
        queue: None,
    };
    let id = store::start_bulk(
        &mut conn,
        &store::BulkAction::Cancel,
        &filter,
        &"ops".try_into().unwrap(),
        &"cleanup".try_into().unwrap(),
    )
    .await
    .unwrap();
    let first = store::resume_bulk(&mut conn, id, Duration::ZERO)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (first.affected, first.stopped),
        (500, store::BulkStop::BudgetSpent)
    );
    let id = id.to_string();
    let r = post(app(&db), "/bulk", &[("action_id", id.as_str())]).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    assert!(
        r.body.contains("<p id=\"bulk-result\">100 cancelled</p>"),
        "{}",
        r.body
    );
    // That call came back short: Run again starts a new action with the same filters.
    assert!(r.body.contains("Run again"), "{}", r.body);
    assert!(
        r.body.contains("name=\"task_name_base64\" value=\"YQ==\""),
        "{}",
        r.body
    );
    assert!(
        r.body.contains("name=\"reason\" value=\"cleanup\""),
        "{}",
        r.body
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_admin_actions WHERE operator = 'ops'")
            .await,
        1
    );
    assert_eq!(
        db.scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_action_tasks WHERE action_id = {id}"
        ))
        .await,
        600
    );
    let r = post(app(&db), "/bulk", &[("action_id", "999999")]).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND, "{}", r.body);
    db.cleanup().await;
}

/// Every batch of an action is audited under the operator who started it, so only that operator
/// can run more of it. Anyone else starts an action of their own.
#[tokio::test]
async fn only_the_operator_who_started_an_action_can_continue_it() {
    let db = TestDb::new().await;
    sql(
        &db,
        &common::with_payloads(
            "INSERT INTO queue_tasks (task_key, task_name) \
         SELECT 'k' || g, 'a' FROM generate_series(1, 600) g",
        ),
    )
    .await;
    let mut conn = db.pool.get().await.unwrap();
    let filter = store::BulkFilter {
        task_name: pg_task_scheduler::TaskName::try_from("a").unwrap(),
        queue: None,
    };
    let id = store::start_bulk(
        &mut conn,
        &store::BulkAction::Cancel,
        &filter,
        &"alice".try_into().unwrap(),
        &"cleanup".try_into().unwrap(),
    )
    .await
    .unwrap();
    store::resume_bulk(&mut conn, id, Duration::ZERO)
        .await
        .unwrap();
    let members =
        format!("SELECT count(*) AS n FROM queue_admin_action_tasks WHERE action_id = {id}");
    let cancelled = "SELECT count(*) AS n FROM queue_tasks WHERE status = 'cancelled'";
    assert_eq!(db.scalar(&members).await, 500);
    let action_id = id.to_string();

    // Names compare exactly, so neither another operator nor a near match gets through.
    for other in ["bob", "Alice", "alice "] {
        let r = post(app_as(&db, other), "/bulk", &[("action_id", &action_id)]).await;
        assert_eq!(r.status, StatusCode::FORBIDDEN, "{other:?}: {}", r.body);
        assert!(r.body.contains("started by alice"), "{}", r.body);
        assert_eq!(db.scalar(&members).await, 500);
        assert_eq!(db.scalar(cancelled).await, 500);
    }

    let r = post(app_as(&db, "alice"), "/bulk", &[("action_id", &action_id)]).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    assert!(
        r.body.contains("<p id=\"bulk-result\">100 cancelled</p>"),
        "{}",
        r.body
    );
    assert_eq!(db.scalar(&members).await, 600);
    assert_eq!(
        db.scalar(
            "SELECT count(*) AS n FROM queue_admin_actions \
             WHERE operator = 'alice' AND reason = 'cleanup' AND task_name = 'a'"
        )
        .await,
        1
    );

    // Bob's own confirmed action is audited under Bob.
    queued(&db, "a", "default", "later").await;
    let r = post(
        app_as(&db, "bob"),
        "/bulk",
        &[
            ("action", "cancel"),
            ("task_name_base64", "YQ=="), // "a"
            ("queue_filter", "any"),
            ("confirm_name", "a"),
            ("reason", "mine"),
        ],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    assert_eq!(
        db.scalar(
            "SELECT count(*) AS n FROM queue_admin_action_tasks m \
             JOIN queue_admin_actions a ON a.id = m.action_id WHERE a.operator = 'bob'"
        )
        .await,
        1
    );
    db.cleanup().await;
}

#[tokio::test]
async fn forms_work_under_base_path() {
    let db = TestDb::new().await;
    let id = queued(&db, "a", "default", "k1").await;
    let config = AdminConfig {
        base_path: "/admin".into(),
        ..Default::default()
    };
    let app = Router::new()
        .nest("/admin", router(db.pool.clone(), config))
        .layer(Extension(Operator::new("ops".into()).unwrap()));
    let page = get(app.clone(), &format!("/admin/tasks/{id}")).await;
    let action = page
        .body
        .split("action=\"")
        .nth(1)
        .unwrap()
        .split('"')
        .next()
        .unwrap();
    assert_eq!(action, format!("/admin/tasks/{id}/cancel"));
    let r = post(app.clone(), action, &[("reason", "x")]).await;
    assert_eq!(r.status, StatusCode::SEE_OTHER);
    assert!(r.location.starts_with("/admin/tasks/"), "{}", r.location);
    let r = post(
        app,
        "/admin/queues/pause",
        &[("queue_base64", "cQ=="), ("reason", "x")],
    )
    .await;
    assert_eq!(r.location, "/admin/overview");
    db.cleanup().await;
}

#[tokio::test]
async fn pause_form_with_url_characters() {
    let db = TestDb::new().await;
    let name = "eu/bulk & co #1";
    queued(&db, "a", name, "k1").await;
    let page = get(app(&db), "/").await;
    // Submit this queue's pause form as a browser would.
    let start = page.body.find("action=\"/queues/pause\"").unwrap();
    let start = page.body[..start].rfind("<form").unwrap();
    let end = start + page.body[start..].find("</form>").unwrap();
    let form = &page.body[start..end];
    let r = submit_to(app(&db), "/queues/pause", form, &[("reason", "x")]).await;
    assert_eq!(r.status, StatusCode::SEE_OTHER);
    let mut conn = db.pool.get().await.unwrap();
    let p = store::paused_queues(&mut conn).await.unwrap();
    assert_eq!(p.len(), 1);
    assert_eq!(p[0].queue.as_str(), name);
    db.cleanup().await;
}

#[tokio::test]
async fn overview_offers_resume_and_replay_all() {
    let db = TestDb::new().await;
    queued(&db, "a", "email", "k1").await;
    sql(&db, &common::with_payloads("INSERT INTO queue_tasks (task_key, task_name, queue, status, completed_at, attempts, max_attempts) \
        VALUES ('d', 'send', 'email', 'dead', now(), 3, 3)")).await;
    sql(&db, "INSERT INTO queue_task_errors (task_id, last_error) SELECT id, 'boom' FROM queue_tasks WHERE task_key = 'd'").await;
    post(
        app(&db),
        "/queues/pause",
        &[("queue_base64", "ZW1haWw="), ("reason", "x")],
    )
    .await;
    let page = get(app(&db), "/").await;
    assert!(
        page.body.contains("action=\"/queues/resume\""),
        "{}",
        page.body
    );
    assert!(
        page.body.contains(
            "href=\"/bulk?action=replay&amp;task_name=send&amp;error_filter=exact&amp;error=boom\""
        ) || page.body.contains(
            "href=\"/bulk?action=replay&#38;task_name=send&#38;error_filter=exact&#38;error=boom\""
        ),
        "{}",
        page.body
    );
    db.cleanup().await;
}

/// The fields a browser submits for the last form in `html`: its hidden inputs, and `typed`. The
/// HTML parser reads CRLF and CR in the page source as LF, and form submission then sends every
/// line break as CRLF, so a raw line break in a hidden value never arrives as it was rendered.
fn browser_fields(html: &str, typed: &[(&str, &str)]) -> Vec<(String, String)> {
    let attr = |tag: &str, name: &str| {
        let start = format!("{name}=\"");
        let value = tag.split_once(&start)?.1.split_once('"')?.0;
        Some(
            value
                .replace("\r\n", "\n")
                .replace('\r', "\n")
                .replace("&lt;", "<")
                .replace("&gt;", ">")
                .replace("&quot;", "\"")
                .replace("&#x27;", "'")
                .replace("&amp;", "&")
                .replace('\n', "\r\n"),
        )
    };
    let form = html.rsplit_once("<form").expect("a form").1;
    form.split("<input ")
        .skip(1)
        .filter(|tag| tag.starts_with("type=\"hidden\""))
        .map(|tag| (attr(tag, "name").unwrap(), attr(tag, "value").unwrap()))
        .chain(typed.iter().map(|(k, v)| ((*k).into(), (*v).into())))
        .collect()
}

/// Submit the last form in `html` as a browser would.
async fn submit_to(app: Router, uri: &str, html: &str, typed: &[(&str, &str)]) -> Res {
    let fields = browser_fields(html, typed);
    let fields: Vec<(&str, &str)> = fields.iter().map(|(k, v)| (&**k, &**v)).collect();
    post(app, uri, &fields).await
}

/// Submit the bulk page's last form as a browser would.
async fn submit(app: Router, page: &Res, typed: &[(&str, &str)]) -> Res {
    submit_to(app, "/bulk", &page.body, typed).await
}

/// One dead `a` task per error, in order; returns their ids.
async fn dead_with_errors(db: &TestDb, errors: &[&str]) -> Vec<i64> {
    let mut ids = Vec::new();
    for (i, error) in errors.iter().enumerate() {
        let id = queued(db, "a", "default", &format!("k{i}")).await;
        kill(db, id, error).await;
        ids.push(id);
    }
    ids
}

/// Make task `id` dead with the stored error `error`.
async fn kill(db: &TestDb, id: i64, error: &str) {
    let mut conn = db.pool.get().await.unwrap();
    diesel_async::RunQueryDsl::execute(
        diesel::sql_query(
            "WITH dead AS (UPDATE queue_tasks SET status = 'dead', completed_at = now(), \
                 attempts = max_attempts WHERE id = $1 RETURNING id) \
             INSERT INTO queue_task_errors (task_id, last_error) SELECT id, $2 FROM dead",
        )
        .bind::<diesel::sql_types::BigInt, _>(id)
        .bind::<diesel::sql_types::Text, _>(error),
        &mut conn,
    )
    .await
    .unwrap();
}

/// The exact error filter and the changed tasks of the newest action.
async fn newest_audit(db: &TestDb) -> (Option<String>, Vec<i64>) {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        filter: Option<String>,
        #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::BigInt>)]
        ids: Vec<i64>,
    }
    let mut conn = db.pool.get().await.unwrap();
    let row = diesel_async::RunQueryDsl::get_result::<Row>(
        diesel::sql_query(
            "SELECT last_error_filter AS filter, \
                 ARRAY(SELECT task_id FROM queue_admin_action_tasks m \
                       WHERE m.action_id = a.id ORDER BY task_id) AS ids \
             FROM queue_admin_actions a ORDER BY id DESC LIMIT 1",
        ),
        &mut conn,
    )
    .await
    .unwrap();
    (row.filter, row.ids)
}

/// Errors that differ only in their line breaks are different groups. The confirm page and Run
/// again must each replay the group that was previewed, through a browser's form submission.
#[tokio::test]
async fn a_browser_replays_exactly_the_previewed_error() {
    let errors = ["x\ny", "x\r\ny", "x\ry", "naïve — 错误 🦀 \"<&'>", ""];
    let db = TestDb::new().await;
    let ids = dead_with_errors(&db, &errors).await;
    for (&id, error) in ids.iter().zip(errors) {
        let query = serde_urlencoded::to_string([
            ("action", "replay"),
            ("task_name", "a"),
            ("error_filter", "exact"),
            ("error", error),
        ])
        .unwrap();
        let confirm = get(app(&db), &format!("/bulk?{query}")).await;
        assert!(
            confirm
                .body
                .contains("<strong class=\"match-count\">1</strong>"),
            "{error:?}: {}",
            confirm.body
        );

        let typed = [("confirm_name", "a"), ("reason", "r")];
        let first = submit(app(&db), &confirm, &typed).await;
        assert_eq!(first.status, StatusCode::OK, "{error:?}: {}", first.body);
        assert_eq!(
            newest_audit(&db).await,
            (Some(error.to_owned()), vec![id]),
            "{error:?}"
        );
        assert_eq!(status_of(&db, id).await, "queued", "{error:?}");

        kill(&db, id, error).await;
        let again = submit(app(&db), &first, &[]).await;
        assert_eq!(again.status, StatusCode::OK, "{error:?}: {}", again.body);
        assert_eq!(
            newest_audit(&db).await,
            (Some(error.to_owned()), vec![id]),
            "run again {error:?}"
        );
        assert_eq!(status_of(&db, id).await, "queued", "run again {error:?}");
        // Dead again for the later errors' turns: it must not match any of them.
        kill(&db, id, error).await;
    }
    db.cleanup().await;
}

/// `missing` and no filter at all keep their meaning through the form: neither carries an error.
#[tokio::test]
async fn a_browser_keeps_missing_and_unrestricted_filters_apart() {
    let db = TestDb::new().await;
    let ids = dead_with_errors(&db, &["", "x"]).await;
    let none = queued(&db, "a", "default", "none").await;
    sql(
        &db,
        &format!(
            "UPDATE queue_tasks SET status = 'dead', completed_at = now(), \
             attempts = max_attempts WHERE id = {none}"
        ),
    )
    .await;
    let typed = [("confirm_name", "a"), ("reason", "r")];
    let page = get(
        app(&db),
        "/bulk?action=replay&task_name=a&error_filter=missing",
    )
    .await;
    submit(app(&db), &page, &typed).await;
    assert_eq!(newest_audit(&db).await, (None, vec![none]));
    let page = get(app(&db), "/bulk?action=replay&task_name=a").await;
    submit(app(&db), &page, &typed).await;
    assert_eq!(newest_audit(&db).await, (None, ids));
    db.cleanup().await;
}

/// A posted error that is not the form's encoding is a 400, and no action starts.
#[tokio::test]
async fn a_malformed_posted_error_starts_nothing() {
    let db = TestDb::new().await;
    let ids = dead_with_errors(&db, &["x"]).await;
    for (field, value) in [
        ("error", "x"),             // A browser may have changed its line breaks.
        ("error_base64", "e"),      // Too short.
        ("error_base64", "%%%%"),   // Not the alphabet.
        ("error_base64", "eA"),     // Unpadded.
        ("error_base64", "eA==\n"), // Trailing text.
        ("error_base64", "/w=="),   // 0xFF: not UTF-8.
        ("error_base64", "eAB4"),   // Holds a NUL, which PostgreSQL text cannot.
    ] {
        let r = post(
            app(&db),
            "/bulk",
            &[
                ("action", "replay"),
                ("task_name_base64", "YQ=="), // "a"
                ("queue_filter", "any"),
                ("error_filter", "exact"),
                (field, value),
                ("confirm_name", "a"),
                ("reason", "r"),
            ],
        )
        .await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{value:?}: {}", r.body);
    }
    // The encoded field belongs to the form; on the confirm link it is refused, not ignored.
    let r = get(
        app(&db),
        "/bulk?action=replay&task_name=a&error_base64=eA%3D%3D",
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.body);
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_admin_actions")
            .await,
        0
    );
    assert_eq!(status_of(&db, ids[0]).await, "dead");
    db.cleanup().await;
}

/// Queue names a browser's line-break rules, HTML or base64 could confuse with one another.
const QUEUES: [&str; 7] = [
    "alpha\nbeta",
    "alpha\r\nbeta",
    "alpha\rbeta",
    "alpha\\nbeta",
    "alpha beta",
    "naïve — 队列 🦀 \"<&'>+/=",
    "plain",
];

/// The queue filter and the changed tasks of the newest action.
async fn newest_queue_audit(db: &TestDb) -> (Option<String>, Vec<i64>) {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
        queue: Option<String>,
    }
    let mut conn = db.pool.get().await.unwrap();
    let row = diesel_async::RunQueryDsl::get_result::<Row>(
        diesel::sql_query("SELECT queue FROM queue_admin_actions ORDER BY id DESC LIMIT 1"),
        &mut conn,
    )
    .await
    .unwrap();
    (row.queue, newest_audit(db).await.1)
}

/// Queues whose names differ only in their line breaks are different queues. Cancel, replay and
/// Run again must each change the queue that was previewed, through a browser's form submission.
#[tokio::test]
async fn a_browser_bulk_action_changes_only_the_previewed_queue() {
    let db = TestDb::new().await;
    let mut ids = Vec::new();
    for (i, queue) in QUEUES.iter().enumerate() {
        ids.push(queued(&db, "a", queue, &format!("k{i}")).await);
    }
    let typed = [("confirm_name", "a"), ("reason", "r")];
    for (&id, queue) in ids.iter().zip(QUEUES) {
        for (action, undo) in [("cancel", "replay"), ("replay", "cancel")] {
            let page = async |action: &str| {
                let query = serde_urlencoded::to_string([
                    ("action", action),
                    ("task_name", "a"),
                    ("queue", queue),
                ])
                .unwrap();
                get(app(&db), &format!("/bulk?{query}")).await
            };
            let want = if action == "cancel" {
                "cancelled"
            } else {
                "queued"
            };
            if status_of(&db, id).await == want {
                submit(app(&db), &page(undo).await, &typed).await;
            }
            let confirm = page(action).await;
            assert!(
                confirm
                    .body
                    .contains("<strong class=\"match-count\">1</strong>"),
                "{action} {queue:?}: {}",
                confirm.body
            );
            let first = submit(app(&db), &confirm, &typed).await;
            assert_eq!(first.status, StatusCode::OK, "{queue:?}: {}", first.body);
            assert_eq!(
                newest_queue_audit(&db).await,
                (Some(queue.to_owned()), vec![id]),
                "{action} {queue:?}"
            );
            assert_eq!(status_of(&db, id).await, want, "{action} {queue:?}");

            submit(app(&db), &page(undo).await, &typed).await;
            assert_ne!(status_of(&db, id).await, want);
            let again = submit(app(&db), &first, &[]).await;
            assert_eq!(again.status, StatusCode::OK, "{queue:?}: {}", again.body);
            assert_eq!(
                newest_queue_audit(&db).await,
                (Some(queue.to_owned()), vec![id]),
                "run again: {action} {queue:?}"
            );
            assert_eq!(
                status_of(&db, id).await,
                want,
                "run again: {action} {queue:?}"
            );
        }
    }
    db.cleanup().await;
}

/// The overview's Pause and Resume buttons act on the queue of their own row.
#[tokio::test]
async fn a_browser_pauses_and_resumes_only_the_queue_of_its_row() {
    let db = TestDb::new().await;
    for (i, queue) in QUEUES.iter().enumerate() {
        queued(&db, "a", queue, &format!("k{i}")).await;
    }
    let mut conn = db.pool.get().await.unwrap();
    for queue in QUEUES {
        // The queue's row is the one that links to its queued tasks.
        let link = format!(
            "/queued?{}\"",
            serde_urlencoded::to_string([("queue", queue)]).unwrap()
        );
        for (action, paused) in [("pause", vec![queue]), ("resume", vec![])] {
            let page = get(app(&db), "/").await;
            let row = page
                .body
                .split("<tr>")
                .find(|row| row.contains(&link))
                .unwrap_or_else(|| panic!("no row for {queue:?}: {}", page.body));
            let uri = format!("/queues/{action}");
            assert!(row.contains(&format!("action=\"{uri}\"")), "{row}");
            let r = submit_to(app(&db), &uri, row, &[("reason", "r")]).await;
            assert_eq!(r.status, StatusCode::SEE_OTHER, "{queue:?}: {}", r.body);
            let now = store::paused_queues(&mut conn).await.unwrap();
            let now: Vec<&str> = now.iter().map(|p| p.queue.as_str()).collect();
            assert_eq!(now, paused, "{action} {queue:?}");
            assert_eq!(
                newest_queue_audit(&db).await.0.as_deref(),
                Some(queue),
                "{action} {queue:?}"
            );
        }
    }
    drop(conn);
    db.cleanup().await;
}

/// A posted form that does not name one queue, or all of them, in the form's own encoding is
/// refused, and starts no action and pauses nothing. Nothing falls back to a wider choice.
#[tokio::test]
async fn a_form_without_one_clear_queue_changes_nothing() {
    let db = TestDb::new().await;
    let id = queued(&db, "a", "q", "k").await;
    let task = ("task_name_base64", "YQ=="); // "a"
    let one = ("queue_filter", "exact");
    let any = ("queue_filter", "any");
    let q = ("queue_base64", "cQ=="); // "q"
    let bad_bulk: &[&[(&str, &str)]] = &[
        &[task],                           // No choice of queue.
        &[task, q],                        // A queue without its filter.
        &[task, one],                      // A filter without its queue.
        &[task, any, q],                   // Both all queues and one.
        &[task, ("queue_filter", ""), q],  // No such filter.
        &[task, ("queue_filter", "q"), q], // No such filter.
        &[task, one, q, q],                // Twice.
        &[task, any, any],                 // Twice.
        &[task, any, ("queue", "")],       // The link's field, which a browser may rewrite.
        &[task, one, q, ("queue", "q")],
        &[one, q, ("task_name", "a")],
        &[task, one, q, ("task_name", "a")],
        &[one, q], // No task name.
        &[("task_name_base64", ""), one, q],
        &[("task_name_base64", "YQ"), one, q],
    ];
    for fields in bad_bulk {
        for action in ["cancel", "replay"] {
            let mut form = vec![("action", action), ("confirm_name", "a"), ("reason", "r")];
            form.extend_from_slice(fields);
            let r = post(app(&db), "/bulk", &form).await;
            assert!(r.status.is_client_error(), "{form:?}: {}", r.body);
        }
    }
    let bad_queue: &[&[(&str, &str)]] = &[
        &[],
        &[("queue", "q")],
        &[("queue", "q"), q],
        &[q, q],
        &[("queue_filter", "any")], // Pausing every queue at once is not offered.
    ];
    for fields in bad_queue {
        for uri in ["/queues/pause", "/queues/resume"] {
            let mut form = vec![("reason", "r")];
            form.extend_from_slice(fields);
            let r = post(app(&db), uri, &form).await;
            assert!(r.status.is_client_error(), "{uri} {form:?}: {}", r.body);
        }
    }
    for encoded in [
        "",       // Empty: the link's "any queue", never a form's.
        "c",      // Too short.
        "%%%%",   // Not the alphabet.
        "cQ",     // Unpadded.
        "cQ==\n", // Trailing text.
        "/w==",   // 0xFF: not UTF-8.
        "cQBx",   // Holds a NUL.
        "IHE=",   // " q": not an identifier.
    ] {
        let bulk = [
            ("action", "cancel"),
            task,
            one,
            ("queue_base64", encoded),
            ("confirm_name", "a"),
            ("reason", "r"),
        ];
        let r = post(app(&db), "/bulk", &bulk).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{encoded:?}: {}", r.body);
        for uri in ["/queues/pause", "/queues/resume"] {
            let r = post(app(&db), uri, &[("queue_base64", encoded), ("reason", "r")]).await;
            assert_eq!(r.status, StatusCode::BAD_REQUEST, "{encoded:?}: {}", r.body);
        }
    }
    // The form's fields are refused on the confirm link, not ignored.
    for extra in [
        "queue_base64=cQ%3D%3D",
        "queue_filter=any",
        "task_name_base64=YQ%3D%3D",
    ] {
        let r = get(
            app(&db),
            &format!("/bulk?action=cancel&task_name=a&{extra}"),
        )
        .await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{extra}: {}", r.body);
    }
    assert_eq!(
        db.scalar(
            "SELECT (SELECT count(*) FROM queue_admin_actions) \
                  + (SELECT count(*) FROM queue_pauses) AS n"
        )
        .await,
        0
    );
    assert_eq!(status_of(&db, id).await, "queued");
    db.cleanup().await;
}

/// A link without a queue means every queue, and its form says so instead of leaving it out.
#[tokio::test]
async fn a_browser_bulk_action_on_all_queues_says_so() {
    let db = TestDb::new().await;
    let mut ids = Vec::new();
    for (i, queue) in QUEUES.iter().enumerate() {
        ids.push(queued(&db, "a", queue, &format!("k{i}")).await);
    }
    let confirm = get(app(&db), "/bulk?action=cancel&task_name=a").await;
    assert!(confirm.body.contains("on all queues"), "{}", confirm.body);
    let fields = browser_fields(&confirm.body, &[]);
    assert!(
        fields.contains(&("queue_filter".into(), "any".into())),
        "{fields:?}"
    );
    let r = submit(
        app(&db),
        &confirm,
        &[("confirm_name", "a"), ("reason", "r")],
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    assert_eq!(newest_queue_audit(&db).await, (None, ids));
    db.cleanup().await;
}

/// Text HTML would show alike, and how the pages show it. The stylesheet keeps repeated spaces.
const LOOKALIKES: [(&str, &str); 9] = [
    ("x\ny", "x\\ny"),
    ("x\r\ny", "x\\r\\ny"),
    ("x\ry", "x\\ry"),
    ("x\\ny", "x\\\\ny"),
    ("x y", "x y"),
    ("x  y", "x  y"),
    ("x\ty", "x\\ty"),
    ("x\u{a0}y", "x\\u{a0}y"),
    ("x\u{200b}y", "x\\u{200b}y"),
];

/// The pages that start an action tell apart queue names that HTML would show alike.
#[tokio::test]
async fn action_pages_tell_similar_queue_names_apart() {
    let db = TestDb::new().await;
    for (i, (queue, shown)) in LOOKALIKES.into_iter().enumerate() {
        queued(&db, "a", queue, &format!("k{i}")).await;
        let query = serde_urlencoded::to_string([("queue", queue)]).unwrap();
        let confirm = get(
            app(&db),
            &format!("/bulk?action=cancel&task_name=a&{query}"),
        )
        .await;
        assert!(
            confirm
                .body
                .contains(&format!("on queue <code>{shown}</code>")),
            "{queue:?}: {}",
            confirm.body
        );
        let overview = get(app(&db), "/").await;
        assert!(
            overview
                .body
                .contains(&format!("/queued?{query}\">{shown}</a>")),
            "{queue:?}: {}",
            overview.body
        );
    }
    db.cleanup().await;
}

/// A failure group's error is shown the same way on the overview, the confirm page and the failed
/// list, and each link still carries it exactly.
#[tokio::test]
async fn pages_tell_similar_errors_apart() {
    let db = TestDb::new().await;
    dead_with_errors(&db, &LOOKALIKES.map(|(error, _)| error)).await;
    for (error, shown) in LOOKALIKES {
        let query = serde_urlencoded::to_string([
            ("task_name", "a"),
            ("error_filter", "exact"),
            ("error", error),
        ])
        .unwrap();
        let overview = get(app(&db), "/").await;
        let link = query.replace('&', "&amp;");
        assert!(
            overview.body.contains(&format!(
                "/failed?{link}\">a</a></td><td><code>{shown}</code></td>"
            )),
            "{error:?}: {}",
            overview.body
        );
        let confirm = get(app(&db), &format!("/bulk?action=replay&{query}")).await;
        assert!(
            confirm
                .body
                .contains(&format!("with error <code>{shown}</code>")),
            "{error:?}: {}",
            confirm.body
        );
        let failed = get(app(&db), &format!("/failed?{query}")).await;
        assert!(
            failed.body.contains(&format!("error <code>{shown}</code>")),
            "{error:?}: {}",
            failed.body
        );
        assert!(
            failed.body.contains(&format!("<td>{shown}</td>")),
            "{error:?}: {}",
            failed.body
        );
    }
    db.cleanup().await;
}

/// A failure group with no error, one with an empty error and one whose error is a dash look
/// different, and each replays its own tasks.
#[tokio::test]
async fn the_overview_tells_a_missing_error_from_an_empty_or_dash_one() {
    let db = TestDb::new().await;
    dead_with_errors(&db, &["", "—", "no error"]).await;
    let id = queued(&db, "a", "default", "none").await;
    sql(
        &db,
        &format!("UPDATE queue_tasks SET status = 'dead', completed_at = now() WHERE id = {id}"),
    )
    .await;
    let r = get(app(&db), "/").await;
    for (shown, filter) in [
        ("<small>no error</small>", "missing"),
        ("<code></code>", "exact&amp;error="),
        ("<code>—</code>", "exact&amp;error=%E2%80%94"),
        ("<code>no error</code>", "exact&amp;error=no+error"),
    ] {
        let row = r
            .body
            .lines()
            .find(|l| l.contains(&format!("<td>{shown}</td>")))
            .unwrap_or_else(|| panic!("{shown}: {}", r.body));
        for path in ["/failed?", "/bulk?action=replay&amp;"] {
            let link = format!("href=\"{path}task_name=a&amp;error_filter={filter}\"");
            assert!(row.contains(&link), "{link}: {row}");
        }
    }
    db.cleanup().await;
}

/// Every list shows queue names, task names and errors the same way as the pages that start actions.
#[tokio::test]
async fn lists_tell_similar_names_apart() {
    let db = TestDb::new().await;
    let (name, queue) = ("n\tm", "q\u{a0}r");
    let id = queued(&db, name, queue, "queued").await;
    for (key, status) in [("running", "running"), ("dead", "dead"), ("done", "done")] {
        let id = queued(&db, name, queue, key).await;
        let set = match status {
            "running" => {
                "locked_by = 'w', locked_until = now() + interval '1 minute', attempts = 1"
            }
            _ => "completed_at = now()",
        };
        sql(
            &db,
            &format!("UPDATE queue_tasks SET status = '{status}', {set} WHERE id = {id}"),
        )
        .await;
    }
    let in_queue = serde_urlencoded::to_string([("queue", queue)]).unwrap();
    for (uri, shows_name, shows_queue) in [
        ("/", true, true),
        ("/queued", false, true),
        (&*format!("/queued?{in_queue}"), true, true),
        ("/running", true, true),
        ("/completed", true, true),
        ("/failed", true, true),
        (&*format!("/tasks/{id}"), true, true),
    ] {
        let r = get(app(&db), uri).await;
        assert_eq!(r.status, StatusCode::OK, "{uri}: {}", r.body);
        assert_eq!(r.body.contains("n\\tm"), shows_name, "{uri}: {}", r.body);
        assert_eq!(
            r.body.contains("q\\u{a0}r"),
            shows_queue,
            "{uri}: {}",
            r.body
        );
        for raw in [name, queue] {
            assert!(!r.body.contains(&format!("{raw}<")), "{uri}: {}", r.body);
        }
    }
    db.cleanup().await;
}

/// The overview does not offer "Replay all" for a failure group whose task name cannot be typed.
#[tokio::test]
async fn a_failure_group_is_replayed_only_if_its_name_can_be_typed() {
    let db = TestDb::new().await;
    for name in ["x\ny", "x\ry", "plain"] {
        let id = queued(&db, name, "q", name).await;
        kill(&db, id, "boom").await;
    }
    let r = get(app(&db), "/").await;
    assert!(r.body.contains(">x\\ny</a>"), "{}", r.body);
    assert!(r.body.contains(">x\\ry</a>"), "{}", r.body);
    assert_eq!(r.body.matches("Replay all").count(), 1, "{}", r.body);
    let before = r.body.split("Replay all").next().unwrap();
    let link = before.rsplit("href=").next().unwrap();
    assert!(link.contains("task_name=plain"), "{link}");
    db.cleanup().await;
}

/// A text box cannot hold a line break, so a name with one can never be typed to confirm. No new
/// bulk action is offered for it; one started elsewhere can still be continued.
#[tokio::test]
async fn a_task_name_with_a_line_break_gets_no_new_bulk_action() {
    let db = TestDb::new().await;
    for (name, encoded) in [("x\ny", "eAp5"), ("x\ry", "eA15")] {
        let id = queued(&db, name, "q", name).await;
        let query = serde_urlencoded::to_string([("action", "cancel"), ("task_name", name)]);
        let r = get(app(&db), &format!("/bulk?{}", query.unwrap())).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.body);
        assert!(r.body.contains("line break"), "{}", r.body);
        let r = post(
            app(&db),
            "/bulk",
            &[
                ("action", "cancel"),
                ("task_name_base64", encoded),
                ("queue_filter", "any"),
                ("confirm_name", name),
                ("reason", "r"),
            ],
        )
        .await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.body);
        assert!(r.body.contains("line break"), "{}", r.body);
        assert_eq!(status_of(&db, id).await, "queued");

        let mut conn = db.pool.get().await.unwrap();
        let action = store::start_bulk(
            &mut conn,
            &store::BulkAction::Cancel,
            &store::BulkFilter {
                task_name: pg_task_scheduler::TaskName::try_from(name).unwrap(),
                queue: None,
            },
            &"ops".try_into().unwrap(),
            &common::why(),
        )
        .await
        .unwrap();
        drop(conn);
        let r = post(app(&db), "/bulk", &[("action_id", &action.to_string())]).await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.body);
        assert_eq!(status_of(&db, id).await, "cancelled");
        assert!(!r.body.contains("Run again"), "{}", r.body);
    }
    db.cleanup().await;
}
