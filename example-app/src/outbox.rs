//! A toy outbox relay. It lives in the web role and runs on the app pool.

use std::time::Duration;

use diesel::QueryableByName;
use diesel::sql_query;
use diesel::sql_types::Array;
use diesel::sql_types::BigInt;
use diesel::sql_types::Text;
use diesel_async::AsyncConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use pg_task_scheduler::CommandKey;
use tokio_util::sync::CancellationToken;

use crate::Pool;
use crate::tasks::OrderPlaced;

const POLL: &str = "SELECT o.id, o.command_key, t.topic, p.payload::text AS payload FROM queue_outbox_pending q JOIN queue_outbox o ON o.id = q.outbox_id JOIN queue_outbox_topics t ON t.outbox_id = o.id AND t.topic = 'orders' JOIN queue_outbox_payloads p ON p.outbox_id = o.id ORDER BY q.outbox_id LIMIT $1 FOR UPDATE OF q SKIP LOCKED";
const PUBLISH: &str = "DELETE FROM queue_outbox_pending WHERE outbox_id = ANY($1)";
const REJECT: &str =
    "INSERT INTO outbox_rejected (outbox_id, error) SELECT * FROM unnest($1::bigint[], $2::text[])";
const BATCH_TIMEOUTS: &str = "SET LOCAL statement_timeout = '5s'; SET LOCAL lock_timeout = '5s'; SET LOCAL idle_in_transaction_session_timeout = '5s'";

// The payload as text, so `parse` rejects one JSON value serde_json cannot represent
// without failing the whole batch.
#[derive(QueryableByName)]
struct Pending {
    #[diesel(sql_type = BigInt)]
    id: i64,
    #[diesel(sql_type = Text)]
    command_key: String,
    #[diesel(sql_type = Text)]
    payload: String,
}

/// Every 2 s, in one transaction: lock pending messages, deliver them, then delete their
/// pending rows. A rejection is recorded and its pending row deleted in the same transaction.
///
/// A real relay publishes to its broker inside this step, BEFORE deleting the
/// rows, so a crash re-delivers: delivery is at-least-once and receivers
/// deduplicate by `command_key`. That broker call runs while the rows are locked, so
/// it needs its own deadline. Here "delivery" is a log line.
///
/// Cancellation is checked between batches and wins over a ready tick, so a stop waits
/// for at most the batch in flight. Every step of a batch is bounded by 5 s.
pub async fn relay(pool: Pool, cancel: CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = tick.tick() => {}
        }
        if let Err(e) = deliver_pending(&pool).await {
            tracing::warn!("outbox relay tick failed: {e}");
        }
    }
}

async fn deliver_pending(pool: &Pool) -> Result<(), Box<dyn std::error::Error>> {
    let mut conn = tokio::time::timeout(Duration::from_secs(5), pool.get())
        .await
        .map_err(|_| "pool acquire timed out after 5 s")??;
    conn.transaction::<(), diesel::result::Error, _>(async |conn| {
        conn.batch_execute(BATCH_TIMEOUTS).await?;
        let rows = sql_query(POLL)
            .bind::<BigInt, _>(100_i64)
            .load::<Pending>(conn)
            .await?;
        let mut ids = Vec::with_capacity(rows.len());
        let (mut rejected, mut errors) = (Vec::new(), Vec::new());
        for row in &rows {
            match parse(row) {
                Ok((key, order)) => tracing::info!(
                    "delivered order-placed for order {} (command_key {})",
                    order.order_id,
                    key.as_str()
                ),
                Err(error) => {
                    tracing::warn!("outbox row {} rejected: {error}", row.id);
                    rejected.push(row.id);
                    errors.push(error);
                }
            }
            ids.push(row.id);
        }
        sql_query(REJECT)
            .bind::<Array<BigInt>, _>(rejected)
            .bind::<Array<Text>, _>(errors)
            .execute(conn)
            .await?;
        sql_query(PUBLISH)
            .bind::<Array<BigInt>, _>(ids)
            .execute(conn)
            .await?;
        Ok(())
    })
    .await?;
    Ok(())
}

/// One row's command key and order, or the error text `outbox_rejected` records.
fn parse(row: &Pending) -> Result<(CommandKey, OrderPlaced), String> {
    let key = CommandKey::try_from(row.command_key.as_str()).map_err(|e| e.to_string())?;
    let order = serde_json::from_str(&row.payload).map_err(|e| e.to_string())?;
    Ok((key, order))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::Duration;

    use diesel_async::AsyncConnection;
    use diesel_async::AsyncPgConnection;
    use diesel_async::RunQueryDsl;
    use diesel_async::SimpleAsyncConnection;
    use diesel_async::pooled_connection::AsyncDieselConnectionManager;
    use diesel_async::pooled_connection::ManagerConfig;
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use super::POLL;
    use super::PUBLISH;
    use super::Pending;
    use super::parse;
    use super::relay;
    use crate::Pool;
    use crate::panel;

    const GOOD: &str = r#"{"order_id": 7, "amount_cents": 5}"#;

    #[test]
    fn relay_uses_the_pending_relation_contract() {
        assert_eq!(
            POLL,
            "SELECT o.id, o.command_key, t.topic, p.payload::text AS payload FROM queue_outbox_pending q JOIN queue_outbox o ON o.id = q.outbox_id JOIN queue_outbox_topics t ON t.outbox_id = o.id AND t.topic = 'orders' JOIN queue_outbox_payloads p ON p.outbox_id = o.id ORDER BY q.outbox_id LIMIT $1 FOR UPDATE OF q SKIP LOCKED"
        );
        assert_eq!(
            PUBLISH,
            "DELETE FROM queue_outbox_pending WHERE outbox_id = ANY($1)"
        );
    }

    fn pending(command_key: &str, payload: &str) -> Pending {
        Pending {
            id: 1,
            command_key: command_key.to_owned(),
            payload: payload.to_owned(),
        }
    }

    #[test]
    fn parse_rejects_a_bad_payload_or_command_key() {
        let (key, order) = parse(&pending("k", GOOD)).unwrap();
        assert_eq!((key.as_str(), order.order_id.get()), ("k", 7));
        assert!(
            parse(&pending("k", r#"{"x":1}"#))
                .err()
                .is_some_and(|e| !e.is_empty())
        );
        assert!(parse(&pending("k", r#"{"order_id": 1e400, "amount_cents": 5}"#)).is_err());
        assert!(parse(&pending("", GOOD)).is_err());
    }

    pub(crate) struct TestDb {
        pub(crate) pool: Pool,
        schema: String,
    }

    impl TestDb {
        pub(crate) async fn new() -> Self {
            let url = database_url();
            let schema = format!("pgts_test_{}", Uuid::new_v4().simple());
            let mut admin = AsyncPgConnection::establish(&url).await.expect("connect");
            diesel::sql_query(format!("CREATE SCHEMA \"{schema}\""))
                .execute(&mut admin)
                .await
                .expect("create schema");

            let session_setup = format!("SET search_path TO \"{schema}\"");
            let mut config = ManagerConfig::default();
            config.custom_setup = Box::new(move |url| {
                let setup = session_setup.clone();
                Box::pin(async move {
                    let mut conn = AsyncPgConnection::establish(url).await?;
                    conn.batch_execute(&setup)
                        .await
                        .map_err(diesel::ConnectionError::CouldntSetupConfiguration)?;
                    Ok(conn)
                })
            });
            let pool = Pool::builder(
                AsyncDieselConnectionManager::<AsyncPgConnection>::new_with_config(&url, config),
            )
            .max_size(4)
            .build()
            .expect("pool");
            let db = Self { pool, schema };
            db.install(include_str!(
                "../../migrations/0001_create_queue_tables/up.sql"
            ))
            .await;
            db.install(include_str!("../demo.sql")).await;
            db
        }

        async fn install(&self, sql: &str) {
            let mut conn = self.pool.get().await.expect("connection");
            conn.batch_execute(sql).await.expect("install schema");
        }

        pub(crate) async fn scalar(&self, sql: &str) -> i64 {
            let mut conn = self.pool.get().await.expect("connection");
            diesel::sql_query(sql)
                .get_result::<CountRow>(&mut conn)
                .await
                .expect("scalar query")
                .n
        }

        pub(crate) async fn cleanup(&self) {
            self.pool.close();
            let mut admin = AsyncPgConnection::establish(&database_url())
                .await
                .expect("connect for cleanup");
            diesel::sql_query(format!("DROP SCHEMA \"{}\" CASCADE", self.schema))
                .execute(&mut admin)
                .await
                .expect("drop schema");
        }
    }

    #[derive(diesel::QueryableByName)]
    struct CountRow {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }

    fn database_url() -> String {
        std::env::var("DATABASE_URL")
            .expect("DATABASE_URL must be set to run example-app database tests")
    }

    /// Insert pending outbox commands from `(task_id, command_key, topic, payload)` value rows.
    pub(crate) fn insert_commands(values: &str) -> String {
        format!(
            "WITH v (task_id, command_key, topic, payload) AS (VALUES {values}), \
             inserted AS (\
                 INSERT INTO queue_outbox (task_id, command_key) \
                 SELECT task_id, command_key FROM v RETURNING id, command_key\
             ), topics AS (\
                 INSERT INTO queue_outbox_topics (outbox_id, topic) \
                 SELECT i.id, v.topic FROM inserted i JOIN v USING (command_key)\
             ), payloads AS (\
                 INSERT INTO queue_outbox_payloads (outbox_id, payload) \
                 SELECT i.id, v.payload FROM inserted i JOIN v USING (command_key)\
             ) INSERT INTO queue_outbox_pending (outbox_id) SELECT id FROM inserted"
        )
    }

    async fn insert_batch(db: &TestDb) {
        let mut conn = db.pool.get().await.unwrap();
        diesel::sql_query(insert_commands(
            "(1, 'good-command', 'orders', '{\"order_id\":7,\"amount_cents\":5}'::jsonb), \
                 (2, 'bad-command', 'orders', '{\"order_id\":1e400,\"amount_cents\":5}'::jsonb)",
        ))
        .execute(&mut conn)
        .await
        .unwrap();
    }

    async fn insert_topic_batch(db: &TestDb) {
        let mut conn = db.pool.get().await.unwrap();
        diesel::sql_query(insert_commands(
            "(1, 'orders-command', 'orders', '{\"order_id\":7,\"amount_cents\":5}'::jsonb), \
                 (2, 'billing-command', 'billing', '{\"invoice\":1}'::jsonb)",
        ))
        .execute(&mut conn)
        .await
        .unwrap();
    }

    fn start_relay(db: &TestDb) -> (CancellationToken, tokio::task::JoinHandle<()>) {
        let cancel = CancellationToken::new();
        let task = tokio::spawn(relay(db.pool.clone(), cancel.clone()));
        (cancel, task)
    }

    async fn stop_relay(cancel: CancellationToken, task: tokio::task::JoinHandle<()>) {
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("relay did not stop")
            .expect("relay panicked");
    }

    pub(crate) async fn wait_for_count(db: &TestDb, query: &'static str, expected: i64) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if db.scalar(query).await == expected {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for `{query}` to return {expected}"));
    }

    /// States are `(published, rejected, pending)`, matching the panel's definitions.
    async fn panel_states(db: &TestDb) -> ((bool, bool, bool), (bool, bool, bool)) {
        fn state(row: &panel::OutboxRow) -> (bool, bool, bool) {
            (
                row.delivery == panel::Delivery::Published,
                row.delivery == panel::Delivery::Rejected,
                row.delivery == panel::Delivery::Pending,
            )
        }

        let mut conn = db.pool.get().await.unwrap();
        let panel = panel::load(&mut conn).await.unwrap();
        let valid = panel
            .outbox
            .iter()
            .find(|row| row.order_id.map(|id| id.get()) == Some(7))
            .unwrap();
        let invalid = panel
            .outbox
            .iter()
            .find(|row| row.order_id.is_none())
            .unwrap();
        (state(valid), state(invalid))
    }

    #[tokio::test]
    async fn committed_batch_publishes_valid_and_rejects_invalid_rows() {
        let db = TestDb::new().await;
        insert_batch(&db).await;
        assert_eq!(
            panel_states(&db).await,
            ((false, false, true), (false, false, true))
        );

        let (cancel, task) = start_relay(&db);
        wait_for_count(&db, "SELECT count(*) AS n FROM queue_outbox_pending", 0).await;
        stop_relay(cancel, task).await;

        assert_eq!(
            db.scalar(
                "SELECT count(*) AS n FROM outbox_rejected r JOIN queue_outbox o ON o.id = r.outbox_id \
                 WHERE o.command_key = 'good-command'",
            )
            .await,
            0
        );
        assert_eq!(
            db.scalar(
                "SELECT count(*) AS n FROM outbox_rejected r JOIN queue_outbox o ON o.id = r.outbox_id \
                 WHERE o.command_key = 'bad-command'",
            )
            .await,
            1
        );
        assert_eq!(
            panel_states(&db).await,
            ((true, false, false), (false, true, false))
        );
        db.cleanup().await;
    }

    #[tokio::test]
    async fn rejection_failure_rolls_back_pending_delete_until_relay_retries() {
        let db = TestDb::new().await;
        insert_batch(&db).await;
        let mut conn = db.pool.get().await.unwrap();
        conn.batch_execute(
            "CREATE SEQUENCE rejection_attempts; \
             CREATE FUNCTION fail_rejection() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
                 PERFORM nextval('rejection_attempts'); \
                 RAISE EXCEPTION 'injected rejection failure'; \
             END \
             $$; \
             CREATE TRIGGER fail_rejection BEFORE INSERT ON outbox_rejected \
             FOR EACH ROW EXECUTE FUNCTION fail_rejection()",
        )
        .await
        .unwrap();
        drop(conn);

        let (cancel, task) = start_relay(&db);
        wait_for_count(
            &db,
            "SELECT count(*) AS n FROM rejection_attempts WHERE is_called",
            1,
        )
        .await;
        assert_eq!(
            db.scalar(
                "SELECT count(*) AS n FROM queue_outbox_pending p JOIN queue_outbox o ON o.id = p.outbox_id \
                 WHERE o.command_key = 'bad-command'",
            )
            .await,
            1
        );
        assert_eq!(
            db.scalar("SELECT count(*) AS n FROM outbox_rejected").await,
            0
        );
        assert_eq!(
            panel_states(&db).await,
            ((false, false, true), (false, false, true))
        );

        let mut conn = db.pool.get().await.unwrap();
        conn.batch_execute(
            "DROP TRIGGER fail_rejection ON outbox_rejected; DROP FUNCTION fail_rejection()",
        )
        .await
        .unwrap();
        drop(conn);
        wait_for_count(&db, "SELECT count(*) AS n FROM queue_outbox_pending", 0).await;
        stop_relay(cancel, task).await;

        assert_eq!(
            db.scalar("SELECT count(*) AS n FROM outbox_rejected").await,
            1
        );
        assert_eq!(
            panel_states(&db).await,
            ((true, false, false), (false, true, false))
        );
        db.cleanup().await;
    }

    #[tokio::test]
    async fn other_topic_commands_remain_pending() {
        let db = TestDb::new().await;
        insert_topic_batch(&db).await;

        let (cancel, task) = start_relay(&db);
        wait_for_count(
            &db,
            "SELECT count(*) AS n FROM queue_outbox_pending p JOIN queue_outbox o ON o.id = p.outbox_id \
             WHERE o.command_key = 'orders-command'",
            0,
        )
        .await;
        stop_relay(cancel, task).await;

        assert_eq!(
            db.scalar(
                "SELECT count(*) AS n FROM outbox_rejected r JOIN queue_outbox o ON o.id = r.outbox_id \
                 WHERE o.command_key = 'orders-command'",
            )
            .await,
            0
        );
        assert_eq!(
            db.scalar(
                "SELECT count(*) AS n FROM queue_outbox_pending p JOIN queue_outbox o ON o.id = p.outbox_id \
                 WHERE o.command_key = 'billing-command'",
            )
            .await,
            1
        );
        assert_eq!(
            db.scalar(
                "SELECT count(*) AS n FROM outbox_rejected r JOIN queue_outbox o ON o.id = r.outbox_id \
                 WHERE o.command_key = 'billing-command'",
            )
            .await,
            0
        );
        db.cleanup().await;
    }

    #[tokio::test]
    async fn cancellation_wins_over_a_ready_tick() {
        let db = TestDb::new().await;
        for i in 1..=20_i64 {
            let mut conn = db.pool.get().await.unwrap();
            diesel::sql_query(insert_commands(&format!(
                "({i}, 'command-{i}', 'orders', '{GOOD}'::jsonb)"
            )))
            .execute(&mut conn)
            .await
            .unwrap();
            drop(conn);
            // A fresh interval's first tick is never ready on its first poll, so poll once to
            // arm it, and let a later timer fire, which fires the tick before it. Then both
            // the tick and the cancellation are ready.
            let cancel = CancellationToken::new();
            let mut run = std::pin::pin!(relay(db.pool.clone(), cancel.clone()));
            std::future::poll_fn(|cx| {
                assert!(run.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            tokio::time::sleep(Duration::from_millis(10)).await;
            cancel.cancel();
            run.await;
            assert_eq!(
                db.scalar("SELECT count(*) AS n FROM queue_outbox_pending")
                    .await,
                i,
                "run {i} started a batch after cancellation"
            );
        }
        db.cleanup().await;
    }

    #[tokio::test]
    async fn several_rejections_in_one_batch_are_all_recorded() {
        let db = TestDb::new().await;
        let mut conn = db.pool.get().await.unwrap();
        diesel::sql_query(insert_commands(
            "(1, 'bad-1', 'orders', '{\"x\":1}'::jsonb), \
             (2, 'bad-2', 'orders', '{\"order_id\":1e400,\"amount_cents\":5}'::jsonb), \
             (3, 'bad-3', 'orders', '{\"order_id\":7,\"amount_cents\":0}'::jsonb), \
             (4, 'good', 'orders', '{\"order_id\":7,\"amount_cents\":5}'::jsonb)",
        ))
        .execute(&mut conn)
        .await
        .unwrap();
        drop(conn);

        let (cancel, task) = start_relay(&db);
        wait_for_count(&db, "SELECT count(*) AS n FROM queue_outbox_pending", 0).await;
        stop_relay(cancel, task).await;

        assert_eq!(
            db.scalar(
                "SELECT count(*) AS n FROM outbox_rejected r JOIN queue_outbox o ON o.id = r.outbox_id \
                 WHERE o.command_key LIKE 'bad-%'",
            )
            .await,
            3
        );
        assert_eq!(
            db.scalar(
                "SELECT count(*) AS n FROM outbox_rejected r JOIN queue_outbox o ON o.id = r.outbox_id \
                 WHERE o.command_key = 'good'",
            )
            .await,
            0
        );
        db.cleanup().await;
    }
}
