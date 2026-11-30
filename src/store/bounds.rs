//! The runtime's server-side bounds: one statement and one helper that every bounded runtime
//! transaction starts with.

use std::time::Duration;

use diesel::sql_types;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

use crate::error::SchedulerError;

// Transaction-local (`is_local`), so each setting ends with the caller's transaction.
// `lock_timeout` applies to each lock wait, and a statement can wait more than once, so
// `statement_timeout` bounds each statement as a whole; `idle_in_transaction_session_timeout`
// ends a session whose transaction was abandoned (a dropped future), which releases its locks.
// A current value that is non-zero (0 means none) and smaller than `$1` is kept: the host's
// stricter bound, or a lease left that `BOUND` set. So the two compose as a minimum.
pub(crate) const SET_TIMEOUTS: &str = "SELECT \
     set_config('lock_timeout', CASE WHEN current_setting('lock_timeout')::interval > interval '0' \
              AND current_setting('lock_timeout')::interval < $1::interval \
         THEN current_setting('lock_timeout') ELSE $1 END, true), \
     set_config('statement_timeout', CASE WHEN current_setting('statement_timeout')::interval > interval '0' \
              AND current_setting('statement_timeout')::interval < $1::interval \
         THEN current_setting('statement_timeout') ELSE $1 END, true), \
     set_config('idle_in_transaction_session_timeout', \
         CASE WHEN current_setting('idle_in_transaction_session_timeout')::interval > interval '0' \
              AND current_setting('idle_in_transaction_session_timeout')::interval < $1::interval \
         THEN current_setting('idle_in_transaction_session_timeout') ELSE $1 END, true)";

/// `lock_wait` as a timeout budget for `lock_timeout` and `statement_timeout`: milliseconds
/// rounded up, at least 1 because 0 means no timeout, and at most `i32::MAX` (about 24.8 days),
/// the largest PostgreSQL accepts. A lease longer than that still ends its keeper at the local
/// deadline; only the spawned heartbeat's waits are capped there.
pub(crate) fn timeout_budget(d: Duration) -> String {
    let ms = i32::try_from(d.as_micros().div_ceil(1000))
        .unwrap_or(i32::MAX)
        .max(1);
    format!("{ms}ms")
}

/// An async closure whose future is `Send`. diesel-async needs that bound from
/// `AsyncConnection::transaction` callers but does not export its own trait for it.
pub(crate) trait SendAsyncFn<T, R>:
    AsyncFnOnce(T) -> R + FnOnce(T) -> <Self as SendAsyncFn<T, R>>::Fut
{
    type Fut: Future<Output = R> + Send;
}

impl<F, T, Fut, R> SendAsyncFn<T, R> for F
where
    F: AsyncFnOnce(T) -> R + FnOnce(T) -> Fut,
    Fut: Future<Output = R> + Send,
{
    type Fut = Fut;
}

/// Bound the rest of the current transaction by `budget`, keeping a stricter non-zero value.
pub(crate) async fn set_timeouts(
    conn: &mut AsyncPgConnection,
    budget: Duration,
) -> Result<(), SchedulerError> {
    diesel::sql_query(SET_TIMEOUTS)
        .bind::<sql_types::Text, _>(timeout_budget(budget))
        .execute(conn)
        .await?;
    Ok(())
}

/// Run `body` in a transaction whose first statement is [`set_timeouts`]`(budget)`, so every
/// lock wait, statement and idle gap in it is bounded. Every bounded runtime transaction uses it.
pub(crate) async fn bounded<T, F>(
    conn: &mut AsyncPgConnection,
    budget: Duration,
    body: F,
) -> Result<T, SchedulerError>
where
    T: Send,
    F: for<'r> AsyncFnOnce(&'r mut AsyncPgConnection) -> Result<T, SchedulerError>
        + for<'r> SendAsyncFn<&'r mut AsyncPgConnection, Result<T, SchedulerError>>
        + Send,
{
    conn.transaction::<T, SchedulerError, _>(async |c| {
        set_timeouts(c, budget).await?;
        body(c).await
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::timeout_budget;

    #[test]
    fn timeout_budget_is_whole_ms_at_least_one_at_most_i32_max() {
        assert_eq!(timeout_budget(Duration::ZERO), "1ms");
        assert_eq!(timeout_budget(Duration::from_micros(1)), "1ms");
        assert_eq!(timeout_budget(Duration::from_micros(1_001)), "2ms");
        assert_eq!(timeout_budget(Duration::from_millis(100)), "100ms");
        assert_eq!(timeout_budget(Duration::MAX), "2147483647ms");
    }
}
