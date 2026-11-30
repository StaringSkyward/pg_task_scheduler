//! A toy outbox relay. It lives in the web role and runs on the app pool.

use std::time::Duration;

use diesel::QueryableByName;
use diesel::deserialize::FromSql;
use diesel::deserialize::{self};
use diesel::pg::Pg;
use diesel::pg::PgValue;
use diesel::sql_query;
use diesel::sql_types::Array;
use diesel::sql_types::BigInt;
use diesel::sql_types::Jsonb;
use diesel::sql_types::Text;
use diesel_async::AsyncConnection;
use diesel_async::RunQueryDsl;
use tokio_util::sync::CancellationToken;

use crate::Pool;
use crate::tasks::OrderPlaced;

const POLL: &str = "SELECT o.id, o.command_key, o.topic, o.payload FROM queue_outbox_pending p JOIN queue_outbox o ON o.id = p.outbox_id WHERE o.topic = 'orders' ORDER BY p.outbox_id LIMIT $1 FOR UPDATE OF p SKIP LOCKED";
const PUBLISH: &str = "DELETE FROM queue_outbox_pending WHERE outbox_id = ANY($1)";

// Raw text lets `split` reject one JSON value serde_json cannot represent without hiding the rest.
struct JsonPayload(String);

fn decode_jsonb(bytes: &[u8]) -> deserialize::Result<String> {
    let (version, json) = bytes
        .split_first()
        .ok_or("Received an empty response from the server")?;
    if *version != 1 {
        return Err("Unsupported JSONB encoding version".into());
    }
    Ok(std::str::from_utf8(json)?.to_owned())
}

impl FromSql<Jsonb, Pg> for JsonPayload {
    fn from_sql(value: PgValue<'_>) -> deserialize::Result<Self> {
        decode_jsonb(value.as_bytes()).map(Self)
    }
}

#[derive(QueryableByName)]
struct Pending {
    #[diesel(sql_type = BigInt)]
    id: i64,
    #[diesel(sql_type = Text)]
    command_key: String,
    #[diesel(sql_type = Jsonb)]
    payload: JsonPayload,
}

/// Every 2 s, in one transaction: lock pending messages, deliver them, then delete their
/// pending rows. A rejection is recorded and its pending row deleted in the same transaction.
///
/// A real relay publishes to its broker inside this step, BEFORE deleting the
/// rows, so a crash re-delivers: delivery is at-least-once and consumers
/// deduplicate by `command_key`. Here "delivery" is a log line.
pub async fn relay(pool: Pool, cancel: CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = tick.tick() => {}
        }
        if let Err(e) = deliver_pending(&pool).await {
            tracing::warn!("outbox relay tick failed: {e}");
        }
    }
}

async fn deliver_pending(pool: &Pool) -> Result<(), Box<dyn std::error::Error>> {
    let mut conn = pool.get().await?;
    conn.transaction::<(), diesel::result::Error, _>(async |conn| {
        let rows = sql_query(POLL)
            .bind::<BigInt, _>(100_i64)
            .load::<Pending>(conn)
            .await?;
        let keys: std::collections::HashMap<i64, String> =
            rows.iter().map(|r| (r.id, r.command_key.clone())).collect();
        let (decoded, rejected) = split(rows.into_iter().map(|r| (r.id, r.payload.0)).collect());
        let mut ids = Vec::new();
        for (id, order) in decoded {
            tracing::info!(
                "delivered order-placed for order {} (command_key {})",
                order.order_id,
                keys.get(&id).map_or("", String::as_str)
            );
            ids.push(id);
        }
        for (id, error) in rejected {
            tracing::warn!("outbox row {id} rejected: {error}");
            sql_query("INSERT INTO outbox_rejected (outbox_id, error) VALUES ($1, $2)")
                .bind::<BigInt, _>(id)
                .bind::<Text, _>(error)
                .execute(conn)
                .await?;
            ids.push(id);
        }
        sql_query(PUBLISH)
            .bind::<Array<BigInt>, _>(ids)
            .execute(conn)
            .await?;
        Ok(())
    })
    .await?;
    Ok(())
}

/// Separates the rows that decode as `OrderPlaced` from those that do not,
/// with the error text. One bad row never hides a good one.
type Split = (Vec<(i64, OrderPlaced)>, Vec<(i64, String)>);

fn split(rows: Vec<(i64, String)>) -> Split {
    let mut decoded = Vec::new();
    let mut rejected = Vec::new();
    for (id, text) in rows {
        match serde_json::from_str::<OrderPlaced>(&text) {
            Ok(order) => decoded.push((id, order)),
            Err(e) => rejected.push((id, e.to_string())),
        }
    }
    (decoded, rejected)
}

#[cfg(test)]
mod tests {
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
    use super::decode_jsonb;
    use super::relay;
    use super::split;
    use crate::Pool;
    use crate::panel;

    const GOOD: &str = r#"{"order_id": 7, "amount_cents": 5}"#;

    fn payload(text: &str) -> String {
        text.to_owned()
    }

    #[test]
    fn relay_uses_the_pending_relation_contract() {
        assert_eq!(
            POLL,
            "SELECT o.id, o.command_key, o.topic, o.payload FROM queue_outbox_pending p JOIN queue_outbox o ON o.id = p.outbox_id WHERE o.topic = 'orders' ORDER BY p.outbox_id LIMIT $1 FOR UPDATE OF p SKIP LOCKED"
        );
        assert_eq!(
            PUBLISH,
            "DELETE FROM queue_outbox_pending WHERE outbox_id = ANY($1)"
        );
    }

    #[test]
    fn jsonb_payload_keeps_an_out_of_range_number_as_text() {
        let text = decode_jsonb(b"\x01{\"order_id\":1e400,\"amount_cents\":5}").unwrap();
        assert_eq!(text, r#"{"order_id":1e400,"amount_cents":5}"#);
    }

    #[test]
    fn a_bad_row_does_not_hide_a_good_one() {
        let (ok, bad) = split(vec![(1, payload(r#"{"x":1}"#)), (2, payload(GOOD))]);
        assert_eq!(ok.len(), 1);
        assert_eq!((ok[0].0, ok[0].1.order_id), (2, 7));
        assert_eq!(bad.len(), 1);
        assert_eq!(bad[0].0, 1);
        assert!(!bad[0].1.is_empty());
    }

    #[test]
    fn an_out_of_range_number_is_rejected_per_row() {
        let (ok, bad) = split(vec![
            (1, payload(r#"{"order_id": 1e400, "amount_cents": 5}"#)),
            (2, payload(GOOD)),
        ]);
        assert_eq!(ok.len(), 1);
        assert_eq!(bad.len(), 1);
        assert_eq!(bad[0].0, 1);
    }

    struct TestDb {
        pool: Pool,
        schema: String,
    }

    impl TestDb {
        async fn new() -> Self {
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

        async fn scalar(&self, sql: &str) -> i64 {
            let mut conn = self.pool.get().await.expect("connection");
            diesel::sql_query(sql)
                .get_result::<CountRow>(&mut conn)
                .await
                .expect("scalar query")
                .n
        }

        async fn cleanup(&self) {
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

    async fn insert_batch(db: &TestDb) {
        let mut conn = db.pool.get().await.unwrap();
        diesel::sql_query(
            "WITH inserted AS (\
                 INSERT INTO queue_outbox (task_key, effect_name, command_key, topic, payload) VALUES \
                     ('good-task', 'order-placed', 'good-command', 'orders', \
                      '{\"order_id\":7,\"amount_cents\":5}'::jsonb), \
                     ('bad-task', 'order-placed', 'bad-command', 'orders', \
                      '{\"order_id\":1e400,\"amount_cents\":5}'::jsonb) \
                 RETURNING id\
             ) INSERT INTO queue_outbox_pending SELECT id FROM inserted",
        )
        .execute(&mut conn)
        .await
        .unwrap();
    }

    async fn insert_topic_batch(db: &TestDb) {
        let mut conn = db.pool.get().await.unwrap();
        diesel::sql_query(
            "WITH inserted AS (\
                 INSERT INTO queue_outbox (task_key, effect_name, command_key, topic, payload) VALUES \
                     ('orders-task', 'order-placed', 'orders-command', 'orders', \
                      '{\"order_id\":7,\"amount_cents\":5}'::jsonb), \
                     ('billing-task', 'billing-invoice', 'billing-command', 'billing', \
                      '{\"invoice\":1}'::jsonb) \
                 RETURNING id\
             ) INSERT INTO queue_outbox_pending SELECT id FROM inserted",
        )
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

    async fn wait_for_count(db: &TestDb, query: &'static str, expected: i64) {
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
            (row.published, row.rejected, !row.published && !row.rejected)
        }

        let mut conn = db.pool.get().await.unwrap();
        let panel = panel::load(&mut conn).await.unwrap();
        let valid = panel
            .outbox
            .iter()
            .find(|row| row.order_id == Some(7))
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
}
