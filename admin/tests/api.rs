#[path = "../../tests/common/mod.rs"]
mod common;
use std::time::Duration;

use axum::Extension;
use axum::Router;
use axum::body::Body;
use axum::http::Method;
use axum::http::Request;
use axum::http::StatusCode;
use common::TestDb;
use pg_task_scheduler_admin::AdminConfig;
use pg_task_scheduler_admin::Operator;
use pg_task_scheduler_admin::router;
use tower::ServiceExt; // for `oneshot`

struct AdminTask;

impl pg_task_scheduler::Task for AdminTask {
    const NAME: &'static str = "admin-task";
    type Args = serde_json::Value;
}

/// The admin router as an authenticated `ops@example` sees it.
fn app(db: &TestDb) -> Router {
    router(db.pool.clone(), AdminConfig::default())
        .layer(Extension(Operator::new("ops@example".into()).unwrap()))
}

/// Send one request through the router and return the response status. `oneshot`
/// consumes the service, so callers pass `app.clone()` when sending twice.
#[cfg(feature = "cron")]
async fn status_of(app: Router, method: Method, uri: String) -> StatusCode {
    app.oneshot(
        Request::builder()
            .method(method)
            .uri(uri)
            .header("sec-fetch-site", "same-origin")
            .body(Body::empty())
            .unwrap(),
    )
    .await
    .unwrap()
    .status()
}

#[cfg(feature = "cron")]
#[tokio::test]
async fn list_jobs_returns_view() {
    let db = TestDb::new().await;
    let id = db
        .insert_job(
            "j",
            "*/5 * * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
        )
        .await;
    // A due job whose stored cron no longer parses, which the materializer rejects.
    let bad = db
        .insert_job(
            "k",
            "*/5 * * * *",
            chrono::Utc::now() - chrono::Duration::minutes(1),
        )
        .await;
    db.set_cron(bad, "garbage").await;
    let mut conn = db.pool.get().await.unwrap();
    pg_task_scheduler::store::materialize_due_jobs(&mut conn)
        .await
        .unwrap();
    drop(conn);
    let diagnostic = db.rejection(bad).await.expect("rejected");

    let (status, body) = send(app(&db), Method::GET, "/api/jobs".into(), None).await;
    assert_eq!(status, StatusCode::OK);
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let cron_error = v[1]["cron_error"].as_str().expect("cron_error").to_owned();
    assert!(cron_error.contains("garbage"), "{cron_error}");
    assert_eq!(
        v,
        serde_json::json!([{
            "id": id.to_string(),
            "name": "j",
            "task_name": "j",
            "cron_expression": "*/5 * * * *",
            "is_paused": false,
            "cron_error": null,
            "rejection": null,
            "materializes": true,
        }, {
            "id": bad.to_string(),
            "name": "k",
            "task_name": "k",
            "cron_expression": "garbage",
            "is_paused": false,
            "cron_error": cron_error,
            "rejection": diagnostic,
            "materializes": false,
        }])
    );
    db.cleanup().await;
}

#[cfg(feature = "cron")]
#[tokio::test]
async fn list_jobs_survives_unreadable_args() {
    let db = TestDb::new().await;
    let id = db
        .insert_job(
            "j",
            "*/5 * * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
        )
        .await;
    db.make_job_args_unreadable(id).await;
    let (status, body) = send(app(&db), Method::GET, "/api/jobs".into(), None).await;
    assert_eq!(status, StatusCode::OK);
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v.as_array().unwrap().len(), 1);
    db.cleanup().await;
}

/// A schedule route's audit rows: `action` on job `id` by the authenticated operator, with
/// reason `r`.
#[cfg(feature = "cron")]
async fn job_audits(db: &TestDb, action: &str, id: uuid::Uuid) -> i64 {
    db.scalar(&format!(
        "SELECT count(*) AS n FROM queue_admin_actions WHERE action = '{action}' \
         AND job_id = '{id}' AND schedule_name = 'j' AND operator = 'ops@example' \
         AND reason = 'r'"
    ))
    .await
}

#[cfg(feature = "cron")]
fn reason_r() -> Option<serde_json::Value> {
    Some(serde_json::json!({ "reason": "r" }))
}

#[cfg(feature = "cron")]
#[tokio::test]
async fn pause_existing_204_missing_404() {
    let db = TestDb::new().await;
    let id = db
        .insert_job(
            "j",
            "*/5 * * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
        )
        .await;
    let app = app(&db);
    let (status, _) = send(
        app.clone(),
        Method::POST,
        format!("/api/jobs/{id}/pause"),
        reason_r(),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(db.is_paused(id).await);
    assert_eq!(job_audits(&db, "pause", id).await, 1);
    let (status, _) = send(
        app,
        Method::POST,
        format!("/api/jobs/{}/pause", uuid::Uuid::new_v4()),
        reason_r(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    db.cleanup().await;
}

#[cfg(feature = "cron")]
#[tokio::test]
async fn resume_existing_204_missing_404() {
    let db = TestDb::new().await;
    let id = db
        .insert_job_full(
            "j",
            "j",
            "*/5 * * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
            3,
            true,
        )
        .await;
    let app = app(&db);
    let (status, _) = send(
        app.clone(),
        Method::POST,
        format!("/api/jobs/{id}/resume"),
        reason_r(),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(!db.is_paused(id).await);
    assert_eq!(job_audits(&db, "resume", id).await, 1);
    let (status, _) = send(
        app,
        Method::POST,
        format!("/api/jobs/{}/resume", uuid::Uuid::new_v4()),
        reason_r(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    db.cleanup().await;
}

#[cfg(feature = "cron")]
#[tokio::test]
async fn delete_existing_204_then_404() {
    let db = TestDb::new().await;
    let id = db
        .insert_job(
            "j",
            "*/5 * * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
        )
        .await;
    let app = app(&db);
    let uri = format!("/api/jobs/{id}/delete");
    // First delete removes the row → 204.
    let (status, _) = send(app.clone(), Method::POST, uri.clone(), reason_r()).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    // Deleting again → 404: proves the first call actually deleted (not a no-op/pause).
    let (status, _) = send(app, Method::POST, uri, reason_r()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // The audit row outlives the schedule.
    assert_eq!(job_audits(&db, "delete", id).await, 1);
    db.cleanup().await;
}

/// `DELETE /api/jobs/:id` is gone: no method is routed at that path, so it is 404 and deletes
/// nothing. The delete path exists for POST only.
#[cfg(feature = "cron")]
#[tokio::test]
async fn delete_route_is_post_only() {
    let db = TestDb::new().await;
    let id = db
        .insert_job(
            "j",
            "*/5 * * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
        )
        .await;
    let app = app(&db);
    assert_eq!(
        status_of(app.clone(), Method::DELETE, format!("/api/jobs/{id}")).await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        status_of(app, Method::GET, format!("/api/jobs/{id}/delete")).await,
        StatusCode::METHOD_NOT_ALLOWED
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM scheduler_jobs").await,
        1
    );
    db.cleanup().await;
}

/// The schedule routes parse their body as replay does: a missing reason is 400 "a reason is
/// required", malformed JSON is axum's own 400, a non-JSON content type is 415, and NUL is 400.
/// None of them changes the schedule or writes an audit row.
#[cfg(feature = "cron")]
#[tokio::test]
async fn schedule_routes_reason_boundary() {
    let db = TestDb::new().await;
    let active = db
        .insert_job(
            "active",
            "*/5 * * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
        )
        .await;
    let paused = db
        .insert_job_full(
            "paused",
            "paused",
            "*/5 * * * *",
            chrono::Utc::now() + chrono::Duration::hours(1),
            3,
            true,
        )
        .await;
    // Each route on a job a valid request would change.
    for uri in [
        format!("/api/jobs/{active}/pause"),
        format!("/api/jobs/{paused}/resume"),
        format!("/api/jobs/{active}/delete"),
    ] {
        let raw = |content_type: &'static str, body: &'static str| {
            let req = Request::builder()
                .method(Method::POST)
                .uri(uri.clone())
                .header("sec-fetch-site", "same-origin")
                .header("content-type", content_type)
                .body(Body::from(body))
                .unwrap();
            let app = app(&db);
            async move {
                let resp = app.oneshot(req).await.unwrap();
                let status = resp.status();
                let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap();
                (status, String::from_utf8_lossy(&bytes).into_owned())
            }
        };
        let (status, body) = raw("application/json", "{}").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert!(body.contains("a reason is required"), "{uri}: {body}");
        let (status, body) = raw("application/json", "{").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert!(!body.contains("a reason is required"), "{uri}: {body}");
        let (status, _) = raw("text/plain", r#"{"reason":"r"}"#).await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{uri}");
        let (status, body) = raw("application/json", r#"{"reason":"a\u0000b"}"#).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(body, "a reason must not contain NUL characters", "{uri}");
    }
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM queue_admin_actions")
            .await,
        0
    );
    assert_eq!(
        db.scalar("SELECT count(*) AS n FROM scheduler_jobs").await,
        2
    );
    assert!(!db.is_paused(active).await);
    assert!(db.is_paused(paused).await);
    db.cleanup().await;
}

async fn enqueue_one(db: &TestDb) -> pg_task_scheduler::TaskId {
    let mut conn = db.pool.get().await.unwrap();
    pg_task_scheduler::enqueue::<AdminTask>(
        &mut conn,
        pg_task_scheduler::TaskKey::try_from("k").unwrap(),
        serde_json::json!({}),
        pg_task_scheduler::EnqueueOptions::immediate(),
    )
    .await
    .unwrap()
    .id()
}

async fn send(
    app: Router,
    method: Method,
    uri: String,
    body: Option<serde_json::Value>,
) -> (StatusCode, Vec<u8>) {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header("sec-fetch-site", "same-origin");
    let body = match body {
        Some(v) => {
            req = req.header("content-type", "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let resp = app.oneshot(req.body(body).unwrap()).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, bytes.to_vec())
}

#[tokio::test]
async fn task_route_returns_view_and_404() {
    let db = TestDb::new().await;
    let id = enqueue_one(&db).await;
    let app = app(&db);
    let (status, body) = send(
        app.clone(),
        Method::GET,
        format!("/api/tasks/{}", id.0),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["id"], id.0);
    assert_eq!(v["task_name"], "admin-task");
    assert_eq!(v["queue"], "default");
    assert_eq!(v["status"], "queued");
    assert_eq!(v["attempts"], 0);
    assert!(v["locked_by"].is_null() && v["last_error"].is_null() && v["completed_at"].is_null());
    assert!(
        v["task_key"]["valid"].is_string() && v["due_at"].is_string() && v["max_attempts"].is_i64()
    );
    let (status, _) = send(app.clone(), Method::GET, "/api/tasks/999999".into(), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(
        app,
        Method::POST,
        format!("/api/tasks/{}/cancel", id.0),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    db.cleanup().await;
}

/// `payload` is `{"json": ...}`, or `{"unreadable": {"text", "error"}}` for a stored payload
/// `serde_json` cannot parse, which the claim poisons and the caller dead-letters.
#[tokio::test]
async fn task_route_payload_is_json_or_unreadable() {
    let db = TestDb::new().await;
    let readable = enqueue_one(&db).await;
    let unreadable = db
        .scalar(
            "WITH t AS (INSERT INTO queue_tasks (task_key, task_name) \
             VALUES ('bad', 'admin-task') RETURNING id), p AS (\
             INSERT INTO queue_task_payloads (task_id, payload) \
             SELECT id, '{\"x\":1e500}'::jsonb FROM t) SELECT id AS n FROM t",
        )
        .await;
    let mut conn = db.pool.get().await.unwrap();
    let batch = pg_task_scheduler::store::claim(
        &mut conn,
        &pg_task_scheduler::WorkerId::generate(),
        &pg_task_scheduler::QueueName::default(),
        &[pg_task_scheduler::TaskName::try_from("admin-task").unwrap()],
        std::num::NonZeroU32::new(2).unwrap(),
        common::lease(std::time::Duration::from_secs(30)),
    )
    .await
    .unwrap();
    for poisoned in &batch.poisoned {
        pg_task_scheduler::store::dead_letter(&mut conn, poisoned)
            .await
            .unwrap();
    }
    let get = |id: i64| send(app(&db), Method::GET, format!("/api/tasks/{id}"), None);

    let (status, body) = get(readable.0).await;
    assert_eq!(status, StatusCode::OK);
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["payload"], serde_json::json!({"json": {}}));
    assert!(v.get("payload_error").is_none());

    let (status, body) = get(unreadable).await;
    assert_eq!(status, StatusCode::OK);
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["status"], "dead");
    let p = v["payload"].as_object().unwrap();
    assert_eq!(p.keys().collect::<Vec<_>>(), ["unreadable"]);
    // PostgreSQL prints the numeric expanded, not as `1e500`.
    let text = p["unreadable"]["text"].as_str().unwrap();
    assert!(text.starts_with(r#"{"x": 1000"#), "{text}");
    assert!(!p["unreadable"]["error"].as_str().unwrap().is_empty());
    assert!(v.get("payload_error").is_none());
    db.cleanup().await;
}

/// `task_key` is `{"valid": ...}`, or `{"invalid": {"text", "error"}}` for a stored key that
/// fails the identifier policy; such a dead letter still opens.
#[tokio::test]
async fn task_route_task_key_is_valid_or_invalid() {
    let db = TestDb::new().await;
    let good = enqueue_one(&db).await;
    // Simulates a database whose CHECK was dropped by hand, which `StoredTaskKey` still covers.
    db.drop_constraint("queue_tasks", "queue_tasks_task_key_identifier")
        .await;
    let bad = db
        .scalar(
            "WITH t AS (INSERT INTO queue_tasks (task_key, task_name) \
             VALUES (repeat('x', 300), 'admin-task') RETURNING id), p AS (\
             INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}'::jsonb FROM t) \
             SELECT id AS n FROM t",
        )
        .await;
    let get = |id: i64| send(app(&db), Method::GET, format!("/api/tasks/{id}"), None);

    let (status, body) = get(good.0).await;
    assert_eq!(status, StatusCode::OK);
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(v["task_key"]["valid"].is_string(), "{v}");

    let (status, body) = get(bad).await;
    assert_eq!(status, StatusCode::OK);
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(
        v["task_key"]["invalid"]["text"].as_str().unwrap().len(),
        300
    );
    assert!(
        !v["task_key"]["invalid"]["error"]
            .as_str()
            .unwrap()
            .is_empty()
    );
    db.cleanup().await;
}

#[tokio::test]
async fn replay_route_requeues_dead_task_and_409s_otherwise() {
    let db = TestDb::new().await;
    let id = enqueue_one(&db).await;
    let app = app(&db);
    let uri = format!("/api/tasks/{}/replay", id.0);
    // The body's `operator` is ignored: the audit records the authenticated identity.
    let req = serde_json::json!({"operator": "mallory", "reason": "fixed config"});
    // Queued, not dead.
    let (status, body) = send(app.clone(), Method::POST, uri.clone(), Some(req.clone())).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body, b"task is not dead or cancelled, or does not exist");
    // Missing.
    let (status, _) = send(
        app.clone(),
        Method::POST,
        "/api/tasks/999999/replay".into(),
        Some(req.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    // Dead.
    let mut conn = db.pool.get().await.unwrap();
    diesel_async::RunQueryDsl::execute(
        diesel::sql_query(format!(
            "WITH dead AS (UPDATE queue_tasks SET status = 'dead', attempts = max_attempts, \
             completed_at = now() WHERE id = {} RETURNING id) \
             INSERT INTO queue_task_errors (task_id, last_error) SELECT id, 'boom' FROM dead",
            id.0
        )),
        &mut conn,
    )
    .await
    .unwrap();
    let (status, _) = send(app.clone(), Method::POST, uri.clone(), Some(req)).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let t = pg_task_scheduler::store::task(&mut conn, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), pg_task_scheduler::TaskStatus::Queued);
    assert_eq!(t.attempts, 0);
    let n = db
        .scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_actions a \
             WHERE a.action = 'replay' AND a.task_id = {} \
             AND operator = 'ops@example' AND reason = 'fixed config'",
            id.0
        ))
        .await;
    assert_eq!(n, 1);
    // Now queued again: second replay conflicts.
    let again = serde_json::json!({"reason": "y"});
    let (status, _) = send(app, Method::POST, uri, Some(again)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    db.cleanup().await;
}

/// Like the forms, the JSON replay requires a reason: blank is 400 and changes nothing; the
/// audit records it trimmed.
#[tokio::test]
async fn replay_route_requires_reason() {
    let db = TestDb::new().await;
    let id = enqueue_one(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    diesel_async::RunQueryDsl::execute(
        diesel::sql_query(format!(
            "WITH dead AS (UPDATE queue_tasks SET status = 'dead', attempts = max_attempts, \
             completed_at = now() WHERE id = {} RETURNING id) \
             INSERT INTO queue_task_errors (task_id, last_error) SELECT id, 'boom' FROM dead",
            id.0
        )),
        &mut conn,
    )
    .await
    .unwrap();
    let uri = format!("/api/tasks/{}/replay", id.0);
    for reason in ["", "   ", "\u{a0}"] {
        let req = serde_json::json!({ "reason": reason });
        let (status, body) = send(app(&db), Method::POST, uri.clone(), Some(req)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{reason:?}");
        assert_eq!(body, b"a reason is required");
    }
    let t = pg_task_scheduler::store::task(&mut conn, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), pg_task_scheduler::TaskStatus::Dead);
    let req = serde_json::json!({ "reason": "  fixed  " });
    let (status, _) = send(app(&db), Method::POST, uri, Some(req)).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let reasons = db
        .scalar(
            "SELECT count(*) AS n FROM queue_admin_actions WHERE action = 'replay' \
             AND reason = 'fixed'",
        )
        .await;
    assert_eq!(reasons, 1);
    db.cleanup().await;
}

/// The replay body is parsed at the boundary: NUL is 400, a missing reason is the same 400 as a
/// blank one, a malformed body is axum's own 400, and a non-JSON content type is 415.
#[tokio::test]
async fn replay_route_reason_boundary() {
    let db = TestDb::new().await;
    let id = enqueue_one(&db).await;
    let mut conn = db.pool.get().await.unwrap();
    diesel_async::RunQueryDsl::execute(
        diesel::sql_query(format!(
            "WITH dead AS (UPDATE queue_tasks SET status = 'dead', attempts = max_attempts, \
             completed_at = now() WHERE id = {} RETURNING id) \
             INSERT INTO queue_task_errors (task_id, last_error) SELECT id, 'boom' FROM dead",
            id.0
        )),
        &mut conn,
    )
    .await
    .unwrap();
    let uri = format!("/api/tasks/{}/replay", id.0);
    let raw = |content_type: &'static str, body: &'static str| {
        let req = Request::builder()
            .method(Method::POST)
            .uri(uri.clone())
            .header("sec-fetch-site", "same-origin")
            .header("content-type", content_type)
            .body(Body::from(body))
            .unwrap();
        let app = app(&db);
        async move {
            let resp = app.oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            (status, String::from_utf8_lossy(&bytes).into_owned())
        }
    };
    let (status, body) = raw("application/json", r#"{"reason":"a\u0000b"}"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body, "a reason must not contain NUL characters");
    let (status, body) = raw("application/json", "{}").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.contains("a reason is required"), "{body}");
    let (status, body) = raw("application/json", "{").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(!body.contains("a reason is required"), "{body}");
    let (status, _) = raw("text/plain", r#"{"reason":"r"}"#).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let t = pg_task_scheduler::store::task(&mut conn, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.state.status(), pg_task_scheduler::TaskStatus::Dead);
    db.cleanup().await;
}

#[derive(diesel::QueryableByName)]
struct Setting {
    #[diesel(sql_type = diesel::sql_types::Text)]
    v: String,
}

const SHOW_TIMEOUT: &str = "SELECT current_setting('statement_timeout') AS v";
const SHOW_IDLE: &str = "SELECT current_setting('idle_in_transaction_session_timeout') AS v";

#[tokio::test]
async fn read_sets_statement_timeout_for_its_transaction_only() {
    let db = TestDb::new().await;
    // Inside: the timeout is in force, and so is the same idle-in-transaction timeout, which
    // ends a transaction left open by a read whose future was dropped (client gone).
    let (inside, idle, pid) =
        pg_task_scheduler_admin::db::read(&db.pool, Duration::from_millis(1500), |c| {
            Box::pin(async move {
                let s = diesel_async::RunQueryDsl::get_result::<Setting>(
                    diesel::sql_query(SHOW_TIMEOUT),
                    &mut *c,
                )
                .await?;
                let i = diesel_async::RunQueryDsl::get_result::<Setting>(
                    diesel::sql_query(SHOW_IDLE),
                    &mut *c,
                )
                .await?;
                Ok((s.v, i.v, common::backend_pid(c).await))
            })
        })
        .await
        .unwrap();
    assert_eq!((inside.as_str(), idle.as_str()), ("1500ms", "1500ms"));
    // Back on the same pooled connection, outside the transaction, it did not leak.
    {
        let mut conn = db.pool.get().await.unwrap();
        assert_eq!(
            common::backend_pid(&mut conn).await,
            pid,
            "not the same connection"
        );
        let after = diesel_async::RunQueryDsl::get_result::<Setting>(
            diesel::sql_query(SHOW_TIMEOUT),
            &mut conn,
        )
        .await
        .unwrap()
        .v;
        assert_eq!(after, "0");
        let idle_after = diesel_async::RunQueryDsl::get_result::<Setting>(
            diesel::sql_query(SHOW_IDLE),
            &mut conn,
        )
        .await
        .unwrap()
        .v;
        assert_eq!(idle_after, "0");
    }
    // A statement over the timeout is cancelled.
    let slow = pg_task_scheduler_admin::db::read(&db.pool, Duration::from_millis(50), |c| {
        Box::pin(async move {
            diesel_async::RunQueryDsl::execute(diesel::sql_query("SELECT pg_sleep(2)"), c)
                .await
                .map_err(Into::into)
        })
    })
    .await;
    let err = slow.unwrap_err().to_string();
    assert!(err.contains("statement timeout"), "{err}");
    db.cleanup().await;
}

/// `statement_timeout` as a `db::read` on `pool` with the admin `timeout` sees it.
async fn statement_timeout_in_read(
    pool: &impl pg_task_scheduler::SchedulerPool,
    timeout: Duration,
) -> String {
    pg_task_scheduler_admin::db::read(pool, timeout, |c| {
        Box::pin(async move {
            Ok(
                diesel_async::RunQueryDsl::get_result::<Setting>(
                    diesel::sql_query(SHOW_TIMEOUT),
                    c,
                )
                .await?
                .v,
            )
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn read_keeps_a_stricter_host_statement_timeout() {
    let db = TestDb::new().await;
    let pool = db.pool_with_options(1, "-c statement_timeout=50ms");
    assert_eq!(
        statement_timeout_in_read(&pool, Duration::from_secs(30)).await,
        "50ms"
    );
    pool.close();
    db.cleanup().await;
}

/// Zero is no admin bound: a read keeps the host's settings, not the 1 ms floor a zero budget
/// would get from `set_timeouts`.
#[tokio::test]
async fn read_with_zero_timeout_keeps_host_settings() {
    let db = TestDb::new().await;
    assert_eq!(
        statement_timeout_in_read(&db.pool, Duration::ZERO).await,
        "0"
    );
    pg_task_scheduler_admin::db::read(&db.pool, Duration::ZERO, |c| {
        Box::pin(async move {
            diesel_async::RunQueryDsl::execute(diesel::sql_query("SELECT pg_sleep(0.05)"), c)
                .await
                .map_err(Into::into)
        })
    })
    .await
    .unwrap();
    db.cleanup().await;
}
