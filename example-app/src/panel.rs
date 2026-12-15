//! The page's "In the database" panel: plain SQL reads of the demo tables. The
//! admin UI never shows these.

use diesel::QueryableByName;
use diesel::sql_query;
use diesel::sql_types::BigInt;
use diesel::sql_types::Int4;
use diesel::sql_types::Nullable;
use diesel::sql_types::Text;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

use crate::tasks::OrderId;
use crate::tasks::OrderPlaced;

pub struct Panel {
    /// All `demo_orders` rows.
    pub order_rows: i64,
    /// Orders whose completed task row is still retained, and those tasks' attempts.
    pub retained_done: i64,
    pub retained_attempts: i64,
    pub orders: Vec<OrderRow>,
    pub outbox: Vec<OutboxRow>,
}

#[derive(QueryableByName)]
pub struct OrderRow {
    #[diesel(sql_type = BigInt)]
    pub order_id: i64,
    /// `None` when the task has been pruned.
    #[diesel(sql_type = Nullable<BigInt>)]
    pub task_id: Option<i64>,
    #[diesel(sql_type = Nullable<Int4>)]
    pub attempts: Option<i32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    Pending,
    Published,
    Rejected,
}

impl std::str::FromStr for Delivery {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "pending" => Ok(Self::Pending),
            "published" => Ok(Self::Published),
            "rejected" => Ok(Self::Rejected),
            other => Err(format!("unknown delivery state {other:?}")),
        }
    }
}

impl std::fmt::Display for Delivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Pending => "pending",
            Self::Published => "published",
            Self::Rejected => "rejected",
        })
    }
}

pub struct OutboxRow {
    pub topic: String,
    /// `None` when the payload does not decode as `OrderPlaced`.
    pub order_id: Option<OrderId>,
    pub delivery: Delivery,
}

#[derive(QueryableByName)]
struct RawOutboxRow {
    #[diesel(sql_type = Text)]
    topic: String,
    #[diesel(sql_type = Text)]
    payload: String,
    #[diesel(sql_type = Text)]
    delivery: String,
}

#[derive(QueryableByName)]
struct Counts {
    #[diesel(sql_type = BigInt)]
    order_rows: i64,
    #[diesel(sql_type = BigInt)]
    retained_done: i64,
    #[diesel(sql_type = BigInt)]
    retained_attempts: i64,
}

pub async fn load(
    conn: &mut AsyncPgConnection,
) -> Result<Panel, Box<dyn std::error::Error + Send + Sync>> {
    let counts = sql_query(
        "SELECT count(*) AS order_rows,
                count(t.id) AS retained_done,
                COALESCE(sum(t.attempts), 0)::bigint AS retained_attempts
         FROM demo_orders o
         LEFT JOIN queue_tasks t ON t.id = o.task_id AND t.status = 'done'",
    )
    .get_result::<Counts>(conn)
    .await?;
    let orders = sql_query(
        "SELECT o.id AS order_id, t.id AS task_id, t.attempts
         FROM demo_orders o LEFT JOIN queue_tasks t ON t.id = o.task_id
         ORDER BY o.id DESC LIMIT 10",
    )
    .load::<OrderRow>(conn)
    .await?;
    let raw = sql_query(
        "SELECT t.topic, p.payload::text AS payload,
                CASE WHEN EXISTS (SELECT 1 FROM outbox_rejected r WHERE r.outbox_id = o.id) THEN 'rejected'
                     WHEN EXISTS (SELECT 1 FROM queue_outbox_pending q WHERE q.outbox_id = o.id) THEN 'pending'
                     ELSE 'published' END AS delivery
         FROM queue_outbox o
         JOIN queue_outbox_topics t ON t.outbox_id = o.id
         JOIN queue_outbox_payloads p ON p.outbox_id = o.id
         ORDER BY o.id DESC LIMIT 10",
    )
    .load::<RawOutboxRow>(conn)
    .await?;
    let outbox = raw
        .into_iter()
        .map(|r| {
            Ok(OutboxRow {
                order_id: serde_json::from_str::<OrderPlaced>(&r.payload)
                    .ok()
                    .map(|p| p.order_id),
                topic: r.topic,
                delivery: r.delivery.parse::<Delivery>()?,
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(Panel {
        order_rows: counts.order_rows,
        retained_done: counts.retained_done,
        retained_attempts: counts.retained_attempts,
        orders,
        outbox,
    })
}

#[cfg(test)]
mod tests {
    use diesel_async::RunQueryDsl;

    use super::Delivery;
    use super::load;
    use crate::outbox::tests::TestDb;
    use crate::outbox::tests::insert_commands;

    #[tokio::test]
    async fn panel_counts_orders_against_retained_tasks() {
        let db = TestDb::new().await;
        let mut conn = db.pool.get().await.unwrap();
        // Task A is done with 2 attempts. Task B's row has been deleted.
        diesel::sql_query(
            "WITH t AS (INSERT INTO queue_tasks (task_key, task_name, status, attempts, completed_at) \
                        VALUES ('a', 'place-order', 'done', 2, now()) RETURNING id), \
                  p AS (INSERT INTO queue_task_payloads (task_id, payload) SELECT id, '{}' FROM t) \
             INSERT INTO demo_orders (task_id, amount_cents) \
             SELECT id, 5 FROM t UNION ALL SELECT 999999, 5",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        let panel = load(&mut conn).await.unwrap();
        assert_eq!(
            (
                panel.order_rows,
                panel.retained_done,
                panel.retained_attempts
            ),
            (2, 1, 2)
        );
        drop(conn);
        db.cleanup().await;
    }

    #[tokio::test]
    async fn panel_decodes_order_ids_and_delivery_in_rust() {
        let db = TestDb::new().await;
        let mut conn = db.pool.get().await.unwrap();
        // Inserted oldest first; the panel lists newest first.
        for (n, order_id) in ["\"x\"", "5", "9223372036854775807"].iter().enumerate() {
            diesel::sql_query(insert_commands(&format!(
                "({n}, 'k{n}', 'orders', '{{\"order_id\":{order_id},\"amount_cents\":5}}'::jsonb)"
            )))
            .execute(&mut conn)
            .await
            .unwrap();
        }
        // "x" rejected, 5 published, i64::MAX pending.
        diesel::sql_query(
            "INSERT INTO outbox_rejected (outbox_id, error) \
                 SELECT outbox_id, 'bad' FROM queue_outbox_pending \
                 WHERE outbox_id = (SELECT id FROM queue_outbox WHERE command_key = 'k0')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        diesel::sql_query(
            "DELETE FROM queue_outbox_pending WHERE outbox_id IN \
                 (SELECT id FROM queue_outbox WHERE command_key IN ('k0', 'k1'))",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        let panel = load(&mut conn).await.unwrap();
        let seen: Vec<_> = panel
            .outbox
            .iter()
            .map(|r| (r.order_id.map(|id| id.get()), r.delivery))
            .collect();
        assert_eq!(
            seen,
            [
                (Some(i64::MAX), Delivery::Pending),
                (Some(5), Delivery::Published),
                (None, Delivery::Rejected),
            ]
        );
        drop(conn);
        db.cleanup().await;
    }
}
