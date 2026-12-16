#![doc = include_str!("../README.md")]
#![warn(missing_docs)]
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::FromRequestParts;
use axum::http::HeaderValue;
use axum::http::StatusCode;
use axum::http::header;
use axum::http::request::Parts;
use axum::middleware;
use axum::response::Response;
use pg_task_scheduler::SchedulerPool;
use pg_task_scheduler::store::OverviewParams;

mod actions;
mod api;
pub mod auth;
mod cache;
mod csrf;
pub mod db;
pub mod health;
mod lists;
mod pages;

/// The authenticated identity, inserted as a request extension by the auth layer.
/// Audited actions record it as their operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Operator(pg_task_scheduler::OperatorName);

impl Operator {
    /// Validates an authenticated name, rejecting empty and Unicode-whitespace-only names,
    /// and names containing NUL (PostgreSQL text cannot store it).
    pub fn new(name: String) -> Option<Operator> {
        pg_task_scheduler::OperatorName::try_from(name)
            .ok()
            .map(Operator)
    }

    /// The validated operator name, as the core's audit APIs take it.
    pub fn name(&self) -> &pg_task_scheduler::OperatorName {
        &self.0
    }

    /// The validated operator name.
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

#[axum::async_trait]
impl<S: Send + Sync> FromRequestParts<S> for Operator {
    type Rejection = StatusCode;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, StatusCode> {
        parts
            .extensions
            .get::<Operator>()
            .cloned()
            .ok_or(StatusCode::UNAUTHORIZED)
    }
}

/// When a queue's backlog or lack of progress turns its status amber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueThresholds {
    /// The queue reads `backlog` once its oldest due task has waited longer (default 5 min).
    pub backlog_after: Duration,
    /// A queue with due tasks reads `stalled` once no serving worker has finished one of
    /// its tasks for this long (default 5 min).
    pub stall_after: Duration,
}

impl Default for QueueThresholds {
    fn default() -> Self {
        Self {
            backlog_after: Duration::from_secs(300),
            stall_after: Duration::from_secs(300),
        }
    }
}

/// Status thresholds for every queue, with per-queue overrides.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Thresholds {
    /// Used for queues with no override.
    pub default: QueueThresholds,
    /// Overrides, by queue name.
    pub per_queue: HashMap<String, QueueThresholds>,
}

impl Thresholds {
    /// The thresholds that apply to queue `q`.
    pub fn for_queue(&self, q: &str) -> &QueueThresholds {
        self.per_queue.get(q).unwrap_or(&self.default)
    }
}

/// Settings for [`router`]. Start from `AdminConfig::default()` and set `base_path`.
#[derive(Debug, Clone)]
pub struct AdminConfig {
    /// Prefix the router is mounted under, for links and redirects (e.g. `/admin`).
    pub base_path: String,
    /// The exact browser-facing origin (e.g. `https://admin.example.com`) that
    /// an `Origin`-only request must equal, regardless of proxy use; when
    /// `Sec-Fetch-Site` is present the guard does not consult it. It must be a
    /// bare origin: `http://` or `https://`, a valid host (or bracketed IPv6
    /// literal), an optional port, and no userinfo, trailing slash, path,
    /// query or fragment.
    pub public_origin: Option<String>,
    /// Page auto-refresh interval; 0 turns it off.
    pub refresh_seconds: u64,
    /// The overview is computed at most once per this, shared by every viewer (default 5 s).
    pub overview_cache: Duration,
    /// Rows per list page, and per page of a task's attempts and of its actions (default 50).
    pub page_size: NonZeroU32,
    /// Bound on each read statement (see [`db::read`]) and each wait for a pool connection
    /// (see [`db::acquire`]), keeping a stricter host setting. Zero means no bound and keeps
    /// the host's settings; a positive value rounds up to whole milliseconds.
    pub statement_timeout: Duration,
    /// Bounds for the overview's queries.
    pub overview: OverviewParams,
    /// When a queue's status turns amber.
    pub thresholds: Thresholds,
}

const DEFAULT_PAGE_SIZE: NonZeroU32 = NonZeroU32::new(50).unwrap();

impl Default for AdminConfig {
    fn default() -> Self {
        Self {
            base_path: String::new(),
            public_origin: None,
            refresh_seconds: 10,
            overview_cache: Duration::from_secs(5),
            page_size: DEFAULT_PAGE_SIZE,
            statement_timeout: Duration::from_secs(5),
            overview: OverviewParams::default(),
            thresholds: Thresholds::default(),
        }
    }
}

impl AdminConfig {
    /// Whether `origin` is a bare `http://` or `https://` origin with a valid host,
    /// optional port, and no userinfo, trailing slash, path, query or fragment.
    pub fn valid_public_origin(origin: &str) -> bool {
        let Some(authority) = origin
            .strip_prefix("https://")
            .or_else(|| origin.strip_prefix("http://"))
        else {
            return false;
        };
        if authority.is_empty()
            || authority.contains(['/', '?', '#', '@'])
            || authority
                .chars()
                .any(|c| c.is_whitespace() || c.is_control())
        {
            return false;
        }
        let Some(after_bracket) = authority.strip_prefix('[') else {
            let (host, port) = match authority.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (authority, None),
            };
            return host_valid(host) && port.is_none_or(port_valid);
        };
        let Some((host, rest)) = after_bracket.split_once(']') else {
            return false;
        };
        if host.parse::<std::net::Ipv6Addr>().is_err() {
            return false;
        }
        rest.is_empty() || rest.strip_prefix(':').is_some_and(port_valid)
    }
}

fn host_valid(host: &str) -> bool {
    host.len() <= 253
        && !host.starts_with('.')
        && !host.ends_with('.')
        && !host.contains("..")
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        })
}

fn port_valid(port: &str) -> bool {
    !port.is_empty()
        && port.bytes().all(|b| b.is_ascii_digit())
        && port.parse::<u16>().is_ok_and(|p| p != 0)
}

#[derive(Clone)]
struct AppState<P> {
    pool: P,
    config: Arc<AdminConfig>,
    cache: Arc<cache::OverviewCache>,
}

/// The admin routes. Every route requires an [`Operator`] (401 without one) and every
/// request other than GET, HEAD and OPTIONS passes the CSRF check (403). Every response
/// forbids framing. Add authentication with [`auth::with_basic_auth`],
/// [`auth::with_trusted_header`], or any layer that inserts [`Operator`].
pub fn router<P: SchedulerPool>(pool: P, config: AdminConfig) -> Router {
    let public_origin = config.public_origin.clone();
    let state = AppState {
        pool,
        cache: Arc::new(cache::OverviewCache::new(config.overview_cache)),
        config: Arc::new(config),
    };
    Router::new()
        .merge(pages::routes())
        .merge(api::routes())
        // The last layer added runs first: the operator check, then CSRF.
        .route_layer(middleware::from_fn_with_state(public_origin, csrf::guard))
        .route_layer(middleware::from_fn(require_operator))
        .with_state(state)
        // `layer`, not `route_layer`: unmatched paths and every error response too.
        .layer(middleware::map_response(no_framing))
}

/// Anti-clickjacking: no page may be shown in a frame. The auth layers add it too, so their
/// own 401s carry it.
pub(crate) async fn no_framing(mut res: Response) -> Response {
    let h = res.headers_mut();
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("frame-ancestors 'none'"),
    );
    res
}

async fn require_operator(
    _: Operator,
    req: axum::extract::Request,
    next: middleware::Next,
) -> axum::response::Response {
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::AdminConfig;
    use super::Operator;

    #[test]
    fn operator_rejects_unicode_whitespace() {
        assert!(Operator::new("\u{a0}".into()).is_none());
    }

    #[test]
    fn operator_rejects_nul() {
        assert!(Operator::new("ops\0x".into()).is_none());
    }

    #[test]
    fn public_origin_must_be_a_bare_http_origin() {
        for ok in [
            "https://admin.example.com",
            "http://localhost:8080",
            "https://[::1]",
            "https://[::1]:8443",
            "http://127.0.0.1:1",
        ] {
            assert!(AdminConfig::valid_public_origin(ok), "{ok}");
        }
        for bad in [
            "admin.example.com",
            "ftp://admin.example.com",
            "https://",
            "https://admin.example.com/",
            "https://admin.example.com/admin",
            "https://admin.example.com?x=1",
            "https://admin.example.com#x",
            "https://:443",
            "https://user@host",
            "https://host:bogus",
            "https://host:",
            "https://host:0",
            "https://host:65536",
            "https://[::1",
            "https://[::1]junk",
            "https://[::1]:bogus",
            "https://bad host",
            "https://host\n",
        ] {
            assert!(!AdminConfig::valid_public_origin(bad), "{bad:?}");
        }
    }
}
