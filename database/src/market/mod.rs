use std::collections::{HashMap, HashSet};
use std::time::{Instant, SystemTime};

use anyhow::{Context, Result};
use rfesi::prelude::*;
use tokio_postgres::Client;
use tracing::{debug, info, instrument, warn};

use crate::{db, taxonomy};

/// Syncs live market orders for every region already stored in `regions`
/// (populated by `universe::sync_all`, which must run first).
///
/// A region ESI can't serve right now is skipped until the next pass, keeping
/// its previously stored orders. Any other error, such as a lost database
/// connection, still aborts the sync.
#[instrument(skip_all)]
pub async fn sync_all(esi: &Esi, client: &Client) -> Result<()> {
    let region_ids = db::universe::region_ids(client).await?;
    let total = region_ids.len();
    info!(total, "syncing market orders across regions");
    let mut skipped = 0;
    for (i, region_id) in region_ids.into_iter().enumerate() {
        info!(region_id, progress = i + 1, total, "syncing region orders");
        if let Err(error) = sync_region_orders(esi, client, region_id).await {
            if !crate::esi::is_transient_failure(&error) {
                return Err(error);
            }
            skipped += 1;
            warn!(region_id, error = format!("{error:#}"), "skipping region until next sync");
        }
    }
    info!(total, skipped, "market orders synced");
    Ok(())
}

/// Fetches every order in a region, matches each order's `type_id` against
/// `types` (backfilling via `taxonomy::ensure_type` if a type somehow isn't
/// synced yet, since `market_orders.type_id` is a foreign key), upserts the
/// current order book, and drops any previously-seen order that didn't show
/// up in this poll -- it was filled, cancelled, or expired since.
#[instrument(skip_all, fields(region_id))]
pub async fn sync_region_orders(esi: &Esi, client: &Client, region_id: i32) -> Result<()> {
    let poll_started = SystemTime::now();
    let region_started = Instant::now();

    let mut orders = Vec::new();
    let mut page = 1;
    loop {
        let result = crate::esi::with_retry(async || {
            esi.group_market()
                .get_region_orders(region_id, None, Some(page), None)
                .await
        })
        .await;
        let Some(batch) = crate::esi::next_page(result)
            .with_context(|| format!("fetching orders for region {region_id} page {page}"))?
        else {
            break;
        };
        debug!(page, batch_len = batch.len(), "fetched order page");
        orders.extend(batch);
        page += 1;
    }
    info!(region_id, order_count = orders.len(), "fetched region orders");

    // ESI's order listing isn't a consistent snapshot: on a large, busy
    // region the book can shift while we're still paging through it, so the
    // same order_id can show up on two different pages. Keep the
    // last-seen copy of each so the upsert never tries to touch the same
    // row twice in one statement (Postgres rejects that under ON CONFLICT
    // DO UPDATE).
    let before_dedup = orders.len();
    let orders: Vec<_> = orders
        .into_iter()
        .map(|order| (order.order_id, order))
        .collect::<HashMap<_, _>>()
        .into_values()
        .collect();
    if orders.len() != before_dedup {
        info!(
            region_id,
            duplicates = before_dedup - orders.len(),
            "deduplicated repeated order_ids across pages"
        );
    }

    let type_ids: HashSet<i32> = orders.iter().map(|order| order.type_id).collect();
    for type_id in type_ids {
        taxonomy::ensure_type(esi, client, type_id).await?;
    }

    db::market::upsert_market_orders(client, &orders, region_id).await?;

    let deleted = db::market::delete_stale_orders(client, region_id, poll_started).await?;
    if deleted > 0 {
        info!(region_id, deleted, "removed stale orders");
    }

    info!(
        region_id,
        order_count = orders.len(),
        deleted,
        elapsed_secs = region_started.elapsed().as_secs_f64(),
        "region orders synced"
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    /// Serves region 1 as a permanent 504 and region 2 as a single order.
    async fn fake_esi() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = [0; 4096];
                let n = socket.read(&mut buf).await.unwrap();
                let request = String::from_utf8_lossy(&buf[..n]).into_owned();
                let line = request.lines().next().unwrap_or_default();
                let (status, body) = if line.contains("/markets/1/") {
                    ("504 Gateway Timeout", "")
                } else if line.contains("page=1") {
                    (
                        "200 OK",
                        r#"[{"duration":90,"is_buy_order":false,"issued":"2026-01-01T00:00:00Z",
                        "location_id":1,"min_volume":1,"order_id":20,"price":1.5,"range":"region",
                        "system_id":1,"type_id":1,"volume_remain":1,"volume_total":1}]"#,
                    )
                } else {
                    ("404 Not Found", "")
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        url
    }

    #[tokio::test]
    #[ignore = "needs live ESI and a disposable database"]
    async fn failing_region_is_skipped_and_keeps_its_orders() {
        std::env::var("DATABASE_URL").expect("set DATABASE_URL to a disposable database");
        let client = db::connect().await.unwrap();
        client
            .batch_execute(
                "INSERT INTO regions VALUES (1, 'down'), (2, 'up');
                 INSERT INTO constellations VALUES (1, 1, 'c', 0, 0, 0);
                 INSERT INTO solar_systems VALUES (1, 1, 1, 's', 0, NULL, NULL, 0, 0, 0);
                 INSERT INTO categories VALUES (1, 'c', true);
                 INSERT INTO groups VALUES (1, 1, 'g', true);
                 INSERT INTO types (type_id, group_id, name, description, published)
                 VALUES (1, 1, 't', '', true);
                 INSERT INTO market_orders
                 SELECT id, region, 1, 1, 1, false, 1, 1, 1, 1, 90, now(), 'region',
                        now() - interval '1 hour'
                 FROM (VALUES (10, 1), (21, 2)) AS stored(id, region);",
            )
            .await
            .unwrap();
        let mut esi = EsiBuilder::new()
            .user_agent("database tests")
            .base_api_url(&fake_esi().await)
            .build()
            .unwrap();
        esi.update_spec().await.unwrap();

        sync_all(&esi, &client).await.unwrap();

        // Region 1 keeps its stored order; region 2 gains 20 and drops stale 21.
        let ids: Vec<i64> = client
            .query("SELECT order_id FROM market_orders ORDER BY order_id", &[])
            .await
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(ids, [10, 20]);
    }
}
