#[path = "../../tests/common/mod.rs"]
mod common;
use axum::Extension;
use axum::Router;
use axum::body::Body;
use axum::http::HeaderName;
use axum::http::Method;
use axum::http::Request;
use axum::http::StatusCode;
use axum::http::header;
use axum::response::Response;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use common::TestDb;
use pg_task_scheduler_admin::AdminConfig;
use pg_task_scheduler_admin::Operator;
use pg_task_scheduler_admin::auth::AuthConfigError;
use pg_task_scheduler_admin::auth::BasicUser;
use pg_task_scheduler_admin::auth::hash_password;
use pg_task_scheduler_admin::auth::with_basic_auth;
use pg_task_scheduler_admin::auth::with_trusted_header;
use pg_task_scheduler_admin::router;
use tower::ServiceExt; // for `oneshot`
use uuid::Uuid;

struct AdminTask;

impl pg_task_scheduler::Task for AdminTask {
    const NAME: &'static str = "admin-task";
    type Args = serde_json::Value;
}

async fn enqueue_one(db: &TestDb) -> i64 {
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
    .0
}

async fn kill(db: &TestDb, id: i64) {
    let mut conn = db.pool.get().await.unwrap();
    diesel_async::RunQueryDsl::execute(
        diesel::sql_query(format!(
            "WITH dead AS (UPDATE queue_tasks SET status = 'dead', attempts = max_attempts, \
             completed_at = now() WHERE id = {id} RETURNING id) \
             INSERT INTO queue_task_errors (task_id, last_error) SELECT id, 'boom' FROM dead"
        )),
        &mut conn,
    )
    .await
    .unwrap();
}

/// `method uri` with the given headers; POSTs carry a JSON replay body.
async fn send(app: &Router, method: Method, uri: &str, headers: &[(&str, &str)]) -> Response {
    let mut req = Request::builder().method(method.clone()).uri(uri);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let body = if method == Method::POST {
        req = req.header(header::CONTENT_TYPE, "application/json");
        Body::from(r#"{"reason":"test"}"#)
    } else {
        Body::empty()
    };
    app.clone().oneshot(req.body(body).unwrap()).await.unwrap()
}

#[tokio::test]
async fn every_route_401_without_operator() {
    let db = TestDb::new().await;
    let id = enqueue_one(&db).await;
    let app = router(db.pool.clone(), AdminConfig::default());
    let get = |uri: &str| (Method::GET, uri.to_owned());
    let post = |uri: &str| (Method::POST, uri.to_owned());
    // Every route, so one added outside the operator check fails here.
    #[cfg_attr(not(feature = "cron"), allow(unused_mut))]
    let mut routes = vec![
        get("/"),
        get("/overview"),
        get("/workers"),
        get("/queued?queue=x"),
        get("/running"),
        get("/completed"),
        get("/failed"),
        get("/cancelled"),
        get(&format!("/tasks/{id}")),
        get("/assets/admin.css"),
        get("/assets/admin.js"),
        get("/bulk?action=cancel&task_name=admin-task"),
        post(&format!("/tasks/{id}/cancel")),
        post(&format!("/tasks/{id}/replay")),
        post("/queues/pause"),
        post("/queues/resume"),
        post("/bulk"),
        get(&format!("/api/tasks/{id}")),
        post(&format!("/api/tasks/{id}/replay")),
    ];
    #[cfg(feature = "cron")]
    {
        let job = db.insert_job("j", "*/5 * * * *", chrono::Utc::now()).await;
        routes.extend([
            (Method::GET, "/api/jobs".to_owned()),
            (Method::POST, format!("/api/jobs/{job}/pause")),
            (Method::POST, format!("/api/jobs/{job}/resume")),
            (Method::POST, format!("/api/jobs/{job}/delete")),
        ]);
    }
    for (method, uri) in routes {
        let resp = send(&app, method.clone(), &uri, &[]).await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{method} {uri}");
    }
    // The operator check runs before the CSRF check.
    let resp = send(
        &app,
        Method::POST,
        &format!("/api/tasks/{id}/replay"),
        &[("sec-fetch-site", "cross-site")],
    )
    .await;
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    db.cleanup().await;
}

/// Every response forbids framing (clickjacking): pages, and the 401s of the operator check
/// and of the shipped auth layers.
#[tokio::test]
async fn responses_forbid_framing() {
    let db = TestDb::new().await;
    let bare = || router(db.pool.clone(), AdminConfig::default());
    let page = send(
        &bare().layer(Extension(Operator::new("ops".into()).unwrap())),
        Method::GET,
        "/",
        &[],
    )
    .await;
    assert_eq!(page.status(), StatusCode::OK);
    let no_operator = send(&bare(), Method::GET, "/", &[]).await;
    let basic = send(
        &with_basic_auth(
            bare(),
            vec![BasicUser {
                name: "alice".into(),
                password_hash: hash_password(&Uuid::new_v4().to_string()),
            }],
        )
        .unwrap(),
        Method::GET,
        "/",
        &[],
    )
    .await;
    let trusted = send(
        &with_trusted_header(bare(), HeaderName::from_static("x-forwarded-user")),
        Method::GET,
        "/",
        &[],
    )
    .await;
    for resp in [page, no_operator, basic, trusted] {
        let status = resp.status();
        assert_eq!(resp.headers()["x-frame-options"], "DENY", "{status}");
        assert_eq!(
            resp.headers()["content-security-policy"],
            "frame-ancestors 'none'",
            "{status}"
        );
    }
    db.cleanup().await;
}

const CHALLENGE: &str = r#"Basic realm="pg_task_scheduler admin", charset="UTF-8""#;

fn basic(user: &str, password: &str) -> String {
    format!("Basic {}", BASE64.encode(format!("{user}:{password}")))
}

#[tokio::test]
async fn basic_auth_accepts_valid_rejects_invalid() {
    let db = TestDb::new().await;
    let id = enqueue_one(&db).await;
    let password = Uuid::new_v4().to_string();
    let users = vec![BasicUser {
        name: "alice".into(),
        password_hash: hash_password(&password),
    }];
    let app = with_basic_auth(router(db.pool.clone(), AdminConfig::default()), users).unwrap();
    let uri = format!("/api/tasks/{id}");

    let ok = send(
        &app,
        Method::GET,
        &uri,
        &[("authorization", &basic("alice", &password))],
    )
    .await;
    assert_eq!(ok.status(), StatusCode::OK);

    for bad in [
        vec![("authorization", basic("alice", &Uuid::new_v4().to_string()))],
        vec![("authorization", basic("mallory", &password))],
        // A NUL in the decoded name can never match a configured operator.
        vec![("authorization", basic("ops\0x", &password))],
        vec![("authorization", "Basic not-base64!".to_owned())],
        vec![("authorization", "Bearer abc".to_owned())],
        vec![],
    ] {
        let headers: Vec<(&str, &str)> = bad.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let resp = send(&app, Method::GET, &uri, &headers).await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{bad:?}");
        assert_eq!(
            resp.headers()[header::WWW_AUTHENTICATE],
            CHALLENGE,
            "{bad:?}"
        );
    }

    // Config errors: a hash that does not parse, or is not argon2id.
    let argon2i = hash_password(&password).replacen("$argon2id$", "$argon2i$", 1);
    for hash in ["not a hash".to_owned(), argon2i] {
        let users = vec![BasicUser {
            name: "bob".into(),
            password_hash: hash.clone(),
        }];
        let err = with_basic_auth(router(db.pool.clone(), AdminConfig::default()), users)
            .unwrap_err()
            .to_string();
        assert!(err.contains("bob") && !err.contains(&hash), "{err}");
    }
    db.cleanup().await;
}

#[tokio::test]
async fn trusted_header_sets_operator() {
    let db = TestDb::new().await;
    let id = enqueue_one(&db).await;
    kill(&db, id).await;
    let app = with_trusted_header(
        router(db.pool.clone(), AdminConfig::default()),
        HeaderName::from_static("x-forwarded-user"),
    );
    let uri = format!("/api/tasks/{id}/replay");

    for headers in [
        vec![],
        vec![("x-forwarded-user", "")],
        // Two values: a proxy appended rather than overwrote the client's.
        vec![
            ("x-forwarded-user", "mallory"),
            ("x-forwarded-user", "carol"),
        ],
    ] {
        let resp = send(&app, Method::POST, &uri, &headers).await;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{headers:?}");
    }

    let resp = send(
        &app,
        Method::POST,
        &uri,
        &[
            ("x-forwarded-user", "carol"),
            ("sec-fetch-site", "same-origin"),
        ],
    )
    .await;
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    let n = db
        .scalar(&format!(
            "SELECT count(*) AS n FROM queue_admin_actions a \
             WHERE a.action = 'replay' AND a.task_id = {id} AND operator = 'carol'"
        ))
        .await;
    assert_eq!(n, 1);
    db.cleanup().await;
}

#[tokio::test]
async fn csrf_requires_fetch_metadata_or_exact_public_origin() {
    let db = TestDb::new().await;
    let authed = |config: AdminConfig| {
        router(db.pool.clone(), config)
            .layer(Extension(Operator::new("ops@example".into()).unwrap()))
    };
    let app = authed(AdminConfig::default());
    // A missing task: a request past the CSRF guard gets 409, a rejected one 403.
    let uri = "/api/tasks/999999/replay";
    let cases: [(&[(&str, &str)], StatusCode); 6] = [
        (&[("sec-fetch-site", "cross-site")], StatusCode::FORBIDDEN),
        (&[("sec-fetch-site", "same-site")], StatusCode::FORBIDDEN),
        (
            &[("origin", "https://evil.example"), ("host", "admin.local")],
            StatusCode::FORBIDDEN,
        ),
        (
            &[("origin", "null"), ("host", "admin.local")],
            StatusCode::FORBIDDEN,
        ),
        (&[("origin", "http://admin.local")], StatusCode::FORBIDDEN),
        (&[], StatusCode::FORBIDDEN),
    ];
    for (headers, want) in cases {
        let resp = send(&app, Method::POST, uri, headers).await;
        assert_eq!(resp.status(), want, "{headers:?}");
    }
    // Fetch metadata passes even without public_origin.
    for site in ["same-origin", "none"] {
        let resp = send(&app, Method::POST, uri, &[("sec-fetch-site", site)]).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT, "{site}");
    }
    // Sec-Fetch-Site wins over a matching Origin.
    let resp = send(
        &app,
        Method::POST,
        uri,
        &[
            ("sec-fetch-site", "cross-site"),
            ("origin", "http://admin.local"),
            ("host", "admin.local"),
        ],
    )
    .await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    // Safe methods are not checked.
    for (method, want) in [
        (Method::GET, StatusCode::NOT_FOUND),
        (Method::HEAD, StatusCode::NOT_FOUND),
        (Method::OPTIONS, StatusCode::METHOD_NOT_ALLOWED),
    ] {
        let resp = send(&app, method.clone(), "/api/tasks/999999", &[]).await;
        assert_eq!(resp.status(), want, "{method}");
    }
    #[cfg(feature = "cron")]
    {
        let resp = send(
            &app,
            Method::POST,
            "/api/jobs/00000000-0000-0000-0000-000000000000/delete",
            &[],
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }

    // Behind a proxy that rewrites Host, public_origin is what matches.
    let behind_proxy = authed(AdminConfig {
        public_origin: Some("https://admin.example.com".into()),
        ..AdminConfig::default()
    });
    let resp = send(
        &behind_proxy.clone(),
        Method::POST,
        uri,
        &[
            ("origin", "https://admin.example.com"),
            ("host", "internal:8080"),
        ],
    )
    .await;
    assert_eq!(resp.status(), StatusCode::CONFLICT);
    // A scheme mismatch is rejected even though the host matches.
    let resp = send(
        &behind_proxy,
        Method::POST,
        uri,
        &[("origin", "http://admin.example.com")],
    )
    .await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    db.cleanup().await;
}

#[test]
fn an_unsupported_argon2_version_fails_at_load() {
    let password_hash = hash_password(&Uuid::new_v4().to_string()).replacen("v=19", "v=99", 1);
    let result = with_basic_auth(
        Router::new(),
        vec![BasicUser {
            name: "alice".into(),
            password_hash,
        }],
    );
    assert!(matches!(result, Err(AuthConfigError::InvalidHash { ref user }) if user == "alice"));
}

#[test]
fn an_incomplete_argon2_hash_fails_at_load() {
    let result = with_basic_auth(
        Router::new(),
        vec![BasicUser {
            name: "alice".into(),
            password_hash: "$argon2id$v=99$m=19456,t=2,p=1".into(),
        }],
    );
    assert!(matches!(result, Err(AuthConfigError::InvalidHash { ref user }) if user == "alice"));
}

#[test]
fn a_hash_missing_only_its_output_fails_at_load() {
    let complete = hash_password(&Uuid::new_v4().to_string());
    let password_hash = complete.rsplit_once('$').unwrap().0.to_owned();
    let result = with_basic_auth(
        Router::new(),
        vec![BasicUser {
            name: "alice".into(),
            password_hash,
        }],
    );
    assert!(matches!(result, Err(AuthConfigError::InvalidHash { ref user }) if user == "alice"));
}

#[test]
fn a_valid_hash_still_loads() {
    let result = with_basic_auth(
        Router::new(),
        vec![BasicUser {
            name: "alice".into(),
            password_hash: hash_password(&Uuid::new_v4().to_string()),
        }],
    );
    assert!(result.is_ok());
}

#[test]
fn with_basic_auth_rejects_a_nul_name() {
    let result = with_basic_auth(
        Router::new(),
        vec![BasicUser {
            name: "ops\0x".into(),
            password_hash: hash_password(&Uuid::new_v4().to_string()),
        }],
    );
    assert!(matches!(result, Err(AuthConfigError::InvalidUser { ref user }) if user == "ops\0x"));
}

#[tokio::test]
async fn a_whitespace_trusted_header_is_unauthorized() {
    let app = with_trusted_header(
        Router::new().route("/", axum::routing::get(|| async { StatusCode::OK })),
        HeaderName::from_static("x-forwarded-user"),
    );
    let response = send(&app, Method::GET, "/", &[("x-forwarded-user", "\u{a0}")]).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}
