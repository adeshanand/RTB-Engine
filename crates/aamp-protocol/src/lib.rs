//! AAMP (Agentic Advertising Management Protocol) — all four pillars.
//!
//! ## Discovery   — `discovery::run_discovery_worker`
//! ## Negotiation — `api::build_router` → POST /negotiate/deal
//! ## Authorization (Budget Guard) — `state::BudgetGuard`
//! ## Reporting (Log Ingestion)    — `api::build_router` → POST /events/ingest

pub mod api;
pub mod discovery;
pub mod state;

pub use state::SharedState;

use std::{sync::Arc, time::Duration};

/// Subscribes to the Redis `strategy:updates` pub/sub channel and propagates
/// agent-written bid strategies into the local `BidStrategyStore`.
///
/// Must be spawned as a background Tokio task at engine startup when Redis is
/// configured. Uses a dedicated non-pooled connection (pub/sub connections
/// cannot interleave regular commands). Reconnects automatically on errors.
///
/// Multi-process flow:
///   Agent writes strategy → `upsert_redis()` → HSET + PUBLISH
///   All engine instances receive PUBLISH → call `load_from_redis()` → local update
pub async fn run_strategy_subscriber(redis_url: String, state: Arc<SharedState>) {
    use futures_lite::StreamExt;

    loop {
        let client = match deadpool_redis::redis::Client::open(redis_url.as_str()) {
            Ok(c)  => c,
            Err(e) => {
                tracing::error!(error = %e, "Strategy subscriber: invalid Redis URL");
                return;
            }
        };

        let mut pubsub = match client.get_async_pubsub().await {
            Ok(ps) => ps,
            Err(e) => {
                tracing::warn!(error = %e, "Strategy subscriber: connect failed — retry in 5s");
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                continue;
            }
        };

        if let Err(e) = pubsub.subscribe("strategy:updates").await {
            tracing::warn!(error = %e, "Strategy subscriber: SUBSCRIBE failed — retry in 5s");
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            continue;
        }

        tracing::info!("Strategy pub/sub subscriber connected");

        // `into_on_message()` consumes pubsub and returns a Stream<Item = Msg>.
        // The stream ends when the connection drops; the outer loop reconnects.
        let stream = pubsub.into_on_message();
        tokio::pin!(stream);

        while let Some(msg) = stream.next().await {
            let campaign_id: String = match msg.get_payload() {
                Ok(id) => id,
                Err(e) => {
                    tracing::warn!(error = %e, "Strategy subscriber: bad payload");
                    continue;
                }
            };
            if let Err(e) = state.bid_strategy_store.load_from_redis().await {
                tracing::warn!(
                    error       = %e,
                    campaign_id = %campaign_id,
                    "Strategy subscriber: reload failed"
                );
            } else {
                tracing::debug!(campaign_id = %campaign_id, "Strategy propagated via pub/sub");
            }
        }

        tracing::warn!("Strategy subscriber stream ended — reconnecting in 2s");
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

/// Starts the Axum management API on `port` and the SSP discovery worker.
/// Runs until the process exits. Call from a dedicated Tokio runtime.
///
/// Business Economics: The Axum API handles the slow path:
/// - Budget updates from campaign managers (rare writes, <1 req/sec)
/// - Deal negotiations with SSPs (rare, high-value operations)
/// - Event ingestion from the fast-path for agent feedback loops
///
/// Running it on a dedicated Tokio thread pool (2 cores) ensures Glommio
/// shards (30 cores) never compete with management API latency.
pub async fn run_api(state: Arc<SharedState>, port: u16) -> anyhow::Result<()> {
    let app = api::build_router(Arc::clone(&state));

    // Start SSP discovery worker (runs hourly in the background).
    let disc_state = Arc::clone(&state);
    tokio::spawn(async move {
        discovery::run_discovery_worker(disc_state, Duration::from_secs(3600)).await;
    });

    let addr = format!("0.0.0.0:{port}");
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    tracing::info!(addr = %addr, "AAMP management API listening");

    axum::serve(listener, app).await?;
    Ok(())
}
