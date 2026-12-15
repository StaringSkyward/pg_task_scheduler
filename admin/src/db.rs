//! Bounded reads and pool waits for pages, forms and the JSON API.
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use pg_task_scheduler::SchedulerError;
use pg_task_scheduler::SchedulerPool;

/// A future borrowing the connection for `'c`.
pub type ConnFuture<'c, T> = Pin<Box<dyn Future<Output = Result<T, SchedulerError>> + Send + 'c>>;

/// A connection from `pool`, waiting at most `bound` for one. Zero waits as long as the pool
/// does. Running out of time is [`SchedulerError::Pool`].
pub async fn acquire<P: SchedulerPool>(
    pool: &P,
    bound: Duration,
) -> Result<P::Conn, SchedulerError> {
    if bound.is_zero() {
        return pool.acquire().await.map_err(SchedulerError::Pool);
    }
    tokio::time::timeout(bound, pool.acquire())
        .await
        .map_err(|_| SchedulerError::Pool("timed out waiting for a connection".into()))?
        .map_err(SchedulerError::Pool)
}

/// Run `f` in a transaction on a connection [`acquire`]d within `timeout`. The transaction's
/// first statement bounds `lock_timeout`, `statement_timeout` and
/// `idle_in_transaction_session_timeout` by `timeout` (rounded up to whole milliseconds),
/// keeping a stricter non-zero host value. The idle bound matters when the future is dropped
/// mid-read (client gone): diesel-async leaves the transaction open on the pooled connection,
/// and the server ends that session instead of letting it hold its locks until the next
/// checkout. The settings end with the transaction. Zero means no bound: no wait limit, and the
/// host's settings stay as they are. Actions do not use this: the core bounds their
/// transactions.
pub async fn read<P, T, F>(pool: &P, timeout: Duration, f: F) -> Result<T, SchedulerError>
where
    P: SchedulerPool,
    T: Send,
    F: for<'c> FnOnce(&'c mut AsyncPgConnection) -> ConnFuture<'c, T> + Send,
{
    let mut conn = acquire(pool, timeout).await?;
    conn.transaction(async move |c| {
        if !timeout.is_zero() {
            pg_task_scheduler::store::set_timeouts(c, timeout).await?;
        }
        f(c).await
    })
    .await
}
