use diesel::{QueryableByName, sql_query, sql_types::Text};
use diesel_async::pooled_connection::{AsyncDieselConnectionManager, deadpool::Pool};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use std::time::Duration;

mod enqueue;
#[allow(dead_code)]
mod outbox;
#[allow(dead_code)]
mod shipping;
mod worker;

#[derive(QueryableByName)]
struct Row {
    #[diesel(sql_type = Text)]
    status: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("DATABASE_URL")?;
    let schema = std::env::var("SCHEMA")?;
    // A query string would swallow the appended ?options search_path.
    if url.contains('?') {
        return Err("DATABASE_URL must not contain a query string".into());
    }
    let url = format!("{url}?options=-c%20search_path%3D{schema}");
    let mut conn = AsyncPgConnection::establish(&url).await?;
    enqueue::example(&mut conn, uuid::Uuid::new_v4()).await?;
    let pool = Pool::builder(AsyncDieselConnectionManager::<AsyncPgConnection>::new(url))
        .max_size(24)
        .build()?;
    let status = async {
        loop {
            let rows: Vec<Row> = sql_query("SELECT status FROM queue_tasks")
                .load(&mut conn)
                .await?;
            let [row] = rows.as_slice() else {
                return Err(
                    format!("queue_tasks must hold exactly one task, found {}", rows.len()).into(),
                );
            };
            let status = row.status.clone();
            if status == "done" {
                return Ok::<_, Box<dyn std::error::Error>>(status);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    // Dropping the worker's future when the select ends cancels it.
    let status = tokio::select! {
        r = worker::example(pool) => { r?; String::from("worker stopped early") }
        s = status => s?,
        () = tokio::time::sleep(Duration::from_secs(30)) => String::from("timeout"),
    };
    println!("task status: {status}");
    if status != "done" {
        std::process::exit(1);
    }
    Ok(())
}
