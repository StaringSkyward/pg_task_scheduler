//! Authentication layers. Each one inserts [`Operator`] or answers 401 itself. An
//! embedding application can use its own layer instead: it only has to insert
//! [`Operator`].
use std::collections::HashMap;
use std::sync::Arc;

use argon2::ARGON2ID_IDENT;
use argon2::Argon2;
use argon2::PasswordHash;
use argon2::PasswordHasher;
use argon2::PasswordVerifier;
use axum::Router;
use axum::extract::Request;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::HeaderName;
use axum::http::StatusCode;
use axum::http::header;
use axum::middleware::Next;
use axum::middleware::{self};
use axum::response::IntoResponse;
use axum::response::Response;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use tokio::sync::Semaphore;

use crate::Operator;

/// A basic-auth user. `password_hash` is an argon2id PHC string, as made by
/// [`hash_password`].
#[derive(Clone)]
pub struct BasicUser {
    /// The login name; it becomes the [`Operator`].
    pub name: String,
    /// An argon2id PHC string.
    pub password_hash: String,
}

/// Leaves the hash out, so logging a config never prints it.
impl std::fmt::Debug for BasicUser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BasicUser")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// Why [`with_basic_auth`] rejected its users.
#[derive(Debug, thiserror::Error)]
pub enum AuthConfigError {
    /// No users: nobody could log in.
    #[error("no users: nobody could log in")]
    NoUsers,
    /// Two users share a name; the later would silently replace the earlier.
    #[error("duplicate user name {user:?}")]
    DuplicateUser {
        /// The repeated name.
        user: String,
    },
    /// A user name is blank or contains NUL, so its audit rows could name no operator, or
    /// contains `:`, which a Basic credential cannot carry (it splits at the first one).
    #[error("user name {user:?} is blank, contains NUL, or contains ':'")]
    InvalidUser {
        /// The offending name.
        user: String,
    },
    /// A user's `password_hash` is not an argon2id PHC string the verifier supports.
    #[error("user {user:?}: password_hash is not a supported argon2id PHC string")]
    InvalidHash {
        /// The user's name.
        user: String,
    },
}

/// An argon2id PHC string for `password`, with a random salt and default parameters.
pub fn hash_password(password: &str) -> String {
    Argon2::default()
        .hash_password(password.as_bytes())
        .expect("argon2 with default parameters fails only if the OS random source does")
        .to_string()
}

struct Users {
    hashes: HashMap<String, String>,
    /// Verified for unknown names, so the response time does not reveal which exist.
    dummy: String,
    /// One permit per verify in flight. Each verify holds ~19 MiB and a core for tens
    /// of milliseconds, and anyone can trigger one, so this caps that at one per CPU.
    verifies: Arc<Semaphore>,
}

/// Require HTTP basic auth against `users`; the user name becomes the [`Operator`].
/// Fails on an empty list, a blank name, one with NUL, or one with `:`, a repeated name, or a
/// hash that is not an argon2id PHC string supported by the verifier. Each hash is verified
/// once at startup.
pub fn with_basic_auth(router: Router, users: Vec<BasicUser>) -> Result<Router, AuthConfigError> {
    if users.is_empty() {
        return Err(AuthConfigError::NoUsers);
    }
    let mut hashes = HashMap::new();
    for u in users {
        if Operator::new(u.name.clone()).is_none() || u.name.contains(':') {
            return Err(AuthConfigError::InvalidUser { user: u.name });
        }
        let valid = match PasswordHash::new(&u.password_hash) {
            Ok(h) if h.algorithm == ARGON2ID_IDENT && h.salt.is_some() && h.hash.is_some() => {
                matches!(
                    Argon2::default().verify_password(b"", &h),
                    Ok(()) | Err(argon2::password_hash::Error::PasswordInvalid)
                )
            }
            _ => false,
        };
        if !valid {
            return Err(AuthConfigError::InvalidHash { user: u.name });
        }
        if hashes.contains_key(&u.name) {
            return Err(AuthConfigError::DuplicateUser { user: u.name });
        }
        hashes.insert(u.name, u.password_hash);
    }
    // Default parameters, like `hash_password`, so its cost matches a real user's.
    // ponytail: a user hashed with custom parameters verifies at a different cost than
    // unknown names; derive the dummy from that user's parameters if that ever matters.
    let dummy = hash_password("");
    let cpus = std::thread::available_parallelism().map_or(4, |n| n.get());
    let verifies = Arc::new(Semaphore::new(cpus));
    let users = Arc::new(Users {
        hashes,
        dummy,
        verifies,
    });
    Ok(router
        .layer(middleware::from_fn_with_state(users, basic))
        .layer(middleware::map_response(crate::no_framing)))
}

async fn basic(State(users): State<Arc<Users>>, mut req: Request, next: Next) -> Response {
    let Some((name, password)) = credentials(req.headers()) else {
        return challenge();
    };
    let limit = users.verifies.clone();
    let verified = limited(limit, move || {
        let (hash, known) = match users.hashes.get(&name) {
            Some(h) => (h, true),
            None => (&users.dummy, false),
        };
        let ok = Argon2::default()
            .verify_password(password.as_bytes(), hash.as_str())
            .is_ok();
        (ok && known).then_some(name)
    })
    .await;
    match verified {
        Some(Some(name)) => {
            let Some(operator) = Operator::new(name) else {
                return challenge();
            };
            req.extensions_mut().insert(operator);
            next.run(req).await
        }
        _ => challenge(),
    }
}

/// Run `f` on the blocking pool (argon2 would stall the async workers) once `limit`
/// grants a permit; callers queue for one. The permit moves into the blocking task, so
/// a request dropped mid-verify (client gone) does not free its slot early. `None` if
/// `f` panicked.
async fn limited<R: Send + 'static>(
    limit: Arc<Semaphore>,
    f: impl FnOnce() -> R + Send + 'static,
) -> Option<R> {
    let permit = limit.acquire_owned().await.ok()?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        f()
    })
    .await
    .ok()
}

/// `(user, password)` from `Authorization: Basic base64(user:password)`.
fn credentials(h: &HeaderMap) -> Option<(String, String)> {
    let value = h.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, encoded) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("basic") {
        return None;
    }
    let decoded = String::from_utf8(BASE64.decode(encoded.trim()).ok()?).ok()?;
    let (user, password) = decoded.split_once(':')?;
    Some((user.to_owned(), password.to_owned()))
}

fn challenge() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(
            header::WWW_AUTHENTICATE,
            r#"Basic realm="pg_task_scheduler admin", charset="UTF-8""#,
        )],
    )
        .into_response()
}

/// Take the [`Operator`] from `header`, set by an authenticating proxy. Missing, empty
/// or repeated → 401. Only safe when nothing but the proxy can reach the server, and
/// the proxy overwrites any value the client sent.
pub fn with_trusted_header(router: Router, header: HeaderName) -> Router {
    router
        .layer(middleware::from_fn_with_state(header, trusted))
        .layer(middleware::map_response(crate::no_framing))
}

/// The operator named by a trusted header's raw value. NUL is rejected through
/// [`Operator::new`], like any other invalid name.
fn trusted_operator(value: &[u8]) -> Option<Operator> {
    std::str::from_utf8(value)
        .ok()
        .and_then(|s| Operator::new(s.to_owned()))
}

async fn trusted(State(header): State<HeaderName>, mut req: Request, next: Next) -> Response {
    let mut values = req.headers().get_all(&header).iter();
    // A second value means the proxy appended to a client-supplied one.
    let operator = match (values.next(), values.next()) {
        (Some(v), None) => trusted_operator(v.as_bytes()),
        _ => None,
    };
    let Some(operator) = operator else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    req.extensions_mut().insert(operator);
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::SeqCst;
    use std::time::Duration;

    use uuid::Uuid;

    use super::*;

    fn user(name: &str) -> BasicUser {
        BasicUser {
            name: name.into(),
            password_hash: hash_password(&Uuid::new_v4().to_string()),
        }
    }

    #[test]
    fn with_basic_auth_rejects_no_users() {
        let r = with_basic_auth(Router::new(), vec![]);
        assert!(matches!(r, Err(AuthConfigError::NoUsers)));
    }

    #[test]
    fn with_basic_auth_rejects_a_duplicate_name() {
        let r = with_basic_auth(Router::new(), vec![user("a"), user("a")]);
        assert!(matches!(r, Err(AuthConfigError::DuplicateUser { ref user }) if user == "a"));
    }

    #[test]
    fn with_basic_auth_rejects_a_colon_in_a_name() {
        let r = with_basic_auth(Router::new(), vec![user("a:b")]);
        assert!(matches!(r, Err(AuthConfigError::InvalidUser { ref user }) if user == "a:b"));
    }

    #[test]
    fn with_basic_auth_rejects_a_blank_name() {
        for name in ["", "  "] {
            let r = with_basic_auth(Router::new(), vec![user(name)]);
            assert!(matches!(r, Err(AuthConfigError::InvalidUser { ref user }) if user == name));
        }
    }

    #[test]
    fn with_basic_auth_rejects_a_nul_name() {
        let r = with_basic_auth(Router::new(), vec![user("a\0b")]);
        assert!(matches!(r, Err(AuthConfigError::InvalidUser { ref user }) if user == "a\0b"));
    }

    #[test]
    fn trusted_operator_rejects_nul() {
        assert!(trusted_operator(b"a\0b").is_none());
    }

    /// At most `N` verifies run at once, even when callers give up mid-verify.
    #[tokio::test(flavor = "multi_thread")]
    async fn verifies_are_bounded_even_when_callers_give_up() {
        const N: usize = 2;
        let limit = Arc::new(Semaphore::new(N));
        let running = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let job = || {
            let (running, peak) = (running.clone(), peak.clone());
            move || {
                peak.fetch_max(running.fetch_add(1, SeqCst) + 1, SeqCst);
                std::thread::sleep(Duration::from_millis(50));
                running.fetch_sub(1, SeqCst);
            }
        };
        // Callers that are dropped while their verify runs, like a closed connection.
        let quitters: Vec<_> = (0..8)
            .map(|_| tokio::spawn(limited(limit.clone(), job())))
            .collect();
        tokio::time::timeout(Duration::from_secs(5), async {
            while running.load(SeqCst) < N {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("no verify started");
        quitters.iter().for_each(|q| q.abort());
        let stayers: Vec<_> = (0..8)
            .map(|_| tokio::spawn(limited(limit.clone(), job())))
            .collect();
        for s in stayers {
            s.await.unwrap().unwrap();
        }
        assert_eq!(peak.load(SeqCst), N);
    }
}
