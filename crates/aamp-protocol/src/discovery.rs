//! SSP Discovery worker — AAMP Discovery pillar.
//!
//! Polls SSP `/discovery` endpoints on a configurable interval (default 1 hour)
//! to pull premium inventory metadata and update the SspRegistry.
//!
//! Business Economics: Premium inventory (live sports, breaking news) commands
//! 3–10× higher CPMs than run-of-network placements. Discovering and indexing
//! these segments hourly ensures the agent can target them without a manual
//! refresh cycle — directly raising the Monetizable Value per Task.

use std::{sync::Arc, time::Duration};
use serde::Deserialize;
use tracing::{info, warn};

use crate::state::{SharedState, SspEndpoint};

/// Payload returned by a SSP's /discovery endpoint.
#[derive(Debug, Deserialize)]
struct DiscoveryResponse {
    /// Inventory category labels reported by the SSP.
    #[serde(default)]
    categories:       Vec<String>,
    /// Maximum CPM the SSP will accept on these slots.
    #[serde(default)]
    max_bid_cpm_usd:  Option<f64>,
}

/// Spawns a background loop that refreshes all registered SSP endpoints
/// every `interval`. Designed to run inside a `tokio::spawn`.
///
/// Business Economics: Hourly polling keeps inventory metadata fresh without
/// hammering SSP APIs (which typically rate-limit at ~100 req/min per buyer).
/// An hourly poll of 10 SSPs costs 0.003 req/sec — negligible overhead.
pub async fn run_discovery_worker(state: Arc<SharedState>, interval: Duration) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .user_agent("AgenteRTB-Engine/0.1")
        .build()
        .expect("failed to build reqwest client for discovery worker");

    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    info!(interval_secs = interval.as_secs(), "SSP discovery worker started");

    loop {
        ticker.tick().await;
        run_single_discovery_pass(&client, &state).await;
    }
}

/// Runs one discovery pass over all registered SSPs.
async fn run_single_discovery_pass(client: &reqwest::Client, state: &SharedState) {
    let endpoints = state.ssp_registry.snapshot();

    info!(num_ssps = endpoints.len(), "Starting SSP discovery pass");

    for ep in endpoints {
        match fetch_discovery(client, &ep).await {
            Ok(discovery) => {
                let mut updated = ep.clone();
                updated.categories    = discovery.categories;
                updated.last_updated  = Some(std::time::Instant::now());
                if let Some(max_cpm) = discovery.max_bid_cpm_usd {
                    updated.max_bid_cpm_usd = max_cpm;
                }
                state.ssp_registry.upsert(updated);
                info!(ssp_id = %ep.ssp_id, "Discovery refreshed");
            }
            Err(e) => {
                warn!(ssp_id = %ep.ssp_id, error = %e, "Discovery fetch failed; keeping stale data");
            }
        }
    }
}

async fn fetch_discovery(
    client: &reqwest::Client,
    ep:     &SspEndpoint,
) -> anyhow::Result<DiscoveryResponse> {
    let resp = client
        .get(&ep.discovery_url)
        .send()
        .await?
        .error_for_status()?
        .json::<DiscoveryResponse>()
        .await?;
    Ok(resp)
}
