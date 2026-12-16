use std::ops::DerefMut;

use diesel_async::AsyncPgConnection;

/// Opaque pool error type — wraps any pool error without losing the source.
pub type PoolError = Box<dyn std::error::Error + Send + Sync>;

/// A source of pooled `AsyncPgConnection`s.
///
/// The method is named `acquire` (not `get`) to avoid colliding with the
/// inherent `get` methods on concrete pool types (e.g. deadpool's
/// `Pool::get`).
///
/// # Cancellation
///
/// The worker drops transaction futures at shutdown and when a lease is lost, which returns a
/// connection to the pool with its transaction still open. A pool must never hand that
/// connection out again: the next borrower's writes would join the abandoned transaction and
/// be lost without an error. Discard a returned connection when diesel-async's
/// `diesel_async::pooled_connection::PoolableConnection::is_broken` (there when any of its pool
/// features is on) is true; a ping alone succeeds inside an open transaction. The `deadpool` and `bb8` adapters
/// both do this. A custom implementation must too.
pub trait SchedulerPool: Clone + Send + Sync + 'static {
    /// The guard / smart pointer returned by the pool. Must deref to
    /// `AsyncPgConnection` so callers can pass `&mut *conn` to store fns, and
    /// own its connection (`'static`) so the worker can move it into a spawned heartbeat.
    type Conn: DerefMut<Target = AsyncPgConnection> + Send + 'static;

    /// Takes a connection from the pool, waiting if none is free.
    fn acquire(&self) -> impl std::future::Future<Output = Result<Self::Conn, PoolError>> + Send;
}

#[cfg(feature = "deadpool")]
mod deadpool_impl {
    use diesel_async::pooled_connection::deadpool::Object;
    use diesel_async::pooled_connection::deadpool::Pool;

    use super::*;

    impl SchedulerPool for Pool<AsyncPgConnection> {
        type Conn = Object<AsyncPgConnection>;

        fn acquire(
            &self,
        ) -> impl std::future::Future<Output = Result<Self::Conn, PoolError>> + Send {
            let pool = self.clone();
            async move { pool.get().await.map_err(|e| Box::new(e) as PoolError) }
        }
    }
}

#[cfg(feature = "bb8")]
mod bb8_impl {
    use diesel_async::pooled_connection::bb8::Pool;
    use diesel_async::pooled_connection::bb8::PooledConnection;

    use super::*;

    impl SchedulerPool for Pool<AsyncPgConnection> {
        type Conn = PooledConnection<'static, AsyncPgConnection>;

        fn acquire(
            &self,
        ) -> impl std::future::Future<Output = Result<Self::Conn, PoolError>> + Send {
            let pool = self.clone();
            async move { pool.get_owned().await.map_err(|e| Box::new(e) as PoolError) }
        }
    }
}
