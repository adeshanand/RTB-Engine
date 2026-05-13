//! Fast-Path Engine — primary revenue-generating process.
//!
//! Process layout:
//!   Linux:   Glommio executor pool (bid fast-path, port 8080)
//!          + dedicated std::thread running a Tokio runtime
//!            → Axum AAMP API (management, port 8081)
//!            → SSP Discovery worker (background, hourly)
//!
//!   macOS:   Single Tokio runtime on main thread
//!            → Tokio bid server (port 8080)
//!            → Axum AAMP API (port 8081)
//!
//! Shared state (Arc<SharedState>) is passed to both the bid server and the
//! AAMP API. The two runtimes never share a thread — all coordination is done
//! via std::sync primitives inside SharedState.

mod bid_eval;
mod buffer_pool;
mod config;
mod fbs_bid;
mod http_parser;

use agent::RtbAgent;

#[cfg(target_os = "linux")]
mod engine;

#[cfg(target_os = "linux")]
mod xdp_loader;

#[cfg(not(target_os = "linux"))]
mod engine_dev;

use std::sync::Arc;
use anyhow::Result;
use aamp_protocol::SharedState;
use config::EngineConfig;
use tracing::info;

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("fast_path=info".parse()?)
                .add_directive("aamp_protocol=info".parse()?),
        )
        .init();

    let cfg = EngineConfig::default();
    let state = Arc::new(match std::env::var("REDIS_URL") {
        Ok(url) => SharedState::new_with_redis(&url)
            .expect("Failed to create Redis-backed SharedState"),
        Err(_)  => SharedState::new_in_memory(),
    });

    info!(
        listen_addr    = %cfg.listen_addr,
        worker_threads = cfg.worker_threads,
        ring_depth     = cfg.ring_depth,
        "Agentic RTB Engine starting"
    );

    #[cfg(target_os = "linux")]
    {
        // Spawn the AAMP management API + discovery worker on a dedicated
        // Tokio thread so they never compete with Glommio shard CPU time.
        //
        // Business Economics: Reserving 2 Tokio threads for the slow path
        // (budget updates, SSP discovery) while Glommio owns the remaining
        // N-1 cores for the bid fast-path maximises revenue throughput.
        let api_state      = Arc::clone(&state);
        let agent_state    = Arc::clone(&state);
        let reset_state    = Arc::clone(&state);
        let velocity_state = Arc::clone(&state);
        let sub_state      = Arc::clone(&state);
        let redis_url_opt  = state.redis_url.clone();
        std::thread::Builder::new()
            .name("aamp-api".to_owned())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .expect("failed to build Tokio runtime for AAMP API");
                rt.block_on(async move {
                    // ── Startup: load strategies from Redis ────────────────────
                    if let Err(e) = sub_state.bid_strategy_store.load_from_redis().await {
                        tracing::warn!(error = %e, "Startup Redis strategy load failed");
                    }
                    // ── Strategy pub/sub subscriber ────────────────────────────
                    if let Some(url) = redis_url_opt {
                        let sub_state2 = Arc::clone(&sub_state);
                        tokio::spawn(async move {
                            aamp_protocol::run_strategy_subscriber(url, sub_state2).await;
                        });
                    }
                    // ── Daily budget reset task ────────────────────────────────
                    // Wakes at midnight UTC and resets every campaign's remaining
                    // balance back to its daily_limit. Resets both the local
                    // AtomicI64 and the Redis key so all engine processes reset
                    // simultaneously.
                    //
                    // Business Economics: A missed midnight reset means a $10k/day
                    // campaign stays at $0 for the entire next day — full revenue
                    // loss from zero auction participation.
                    tokio::spawn(async move {
                        loop {
                            let now_secs = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap_or_default()
                                .as_secs();
                            // Seconds remaining until next UTC midnight.
                            let secs_to_midnight = 86_400 - (now_secs % 86_400);
                            tracing::info!(
                                secs_to_midnight,
                                "Daily budget reset scheduled"
                            );
                            tokio::time::sleep(
                                std::time::Duration::from_secs(secs_to_midnight)
                            ).await;

                            for campaign_id in reset_state.budget_guard.campaign_ids() {
                                if let Err(e) = reset_state
                                    .budget_guard
                                    .reset_daily_budget(&campaign_id)
                                    .await
                                {
                                    tracing::error!(
                                        error     = %e,
                                        campaign_id,
                                        "Daily budget reset failed"
                                    );
                                }
                            }
                            tracing::info!("Daily budget reset complete");
                        }
                    });

                    // ── Hourly spend-velocity reset ────────────────────────────
                    // Resets `spent_last_hour_microdollars` on every campaign
                    // each hour so the agent's daily_pace calculation stays fresh.
                    tokio::spawn(async move {
                        let mut interval = tokio::time::interval(
                            std::time::Duration::from_secs(3_600),
                        );
                        loop {
                            interval.tick().await;
                            for id in velocity_state.budget_guard.campaign_ids() {
                                velocity_state.budget_guard.reset_hourly_velocity(&id);
                            }
                            tracing::debug!("Hourly spend-velocity counters reset");
                        }
                    });

                    // ── Phase 4: RtbAgent background optimization task ──────────
                    // Runs every 5 minutes on this Tokio runtime (slow-path thread).
                    // Reads budget pacing + SSP inventory, then calls Claude to
                    // update BidStrategyStore. The hot-path bid_eval reads the
                    // updated strategies via a 50ns RwLock read.
                    //
                    // Business Economics: 5-min cycles = 288 calls/day at ~$0.002
                    // each = ~$0.58/day LLM cost vs ~$100–250/day CPM savings from
                    // bid shading — a >170× daily ROI on the inference cost.
                    let agent = RtbAgent::new(agent_state);
                    tokio::spawn(async move {
                        let mut interval = tokio::time::interval(
                            std::time::Duration::from_secs(300),
                        );
                        loop {
                            tokio::select! {
                                _ = interval.tick() => {}
                                _ = tokio::signal::ctrl_c() => {
                                    tracing::debug!("Agent task: shutdown signal, stopping");
                                    break;
                                }
                            }
                            tokio::select! {
                                result = agent.run_optimization_cycle() => {
                                    if let Err(e) = result {
                                        tracing::warn!(
                                            error = %e,
                                            "Agent optimization cycle failed — \
                                             retrying next interval"
                                        );
                                    }
                                }
                                _ = tokio::signal::ctrl_c() => {
                                    tracing::debug!("Agent cycle interrupted by shutdown");
                                    break;
                                }
                            }
                        }
                    });

                    aamp_protocol::run_api(api_state, 8081).await
                })
                .expect("AAMP API exited with error");
            })?;

        engine::run(cfg, state)?;
    }

    #[cfg(not(target_os = "linux"))]
    {
        tracing::warn!(
            "Non-Linux platform: running Tokio dev fallback. \
             Glommio/io_uring thread-per-core is disabled. \
             NOT for benchmarking."
        );
        // On macOS the dev engine runs its own Tokio runtime, so we build a
        // small helper runtime here just for the agent + API background tasks.
        let agent_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let agent_state    = Arc::clone(&state);
        let reset_state    = Arc::clone(&state);
        let velocity_state = Arc::clone(&state);
        let sub_state      = Arc::clone(&state);
        let redis_url_opt  = state.redis_url.clone();

        // Startup: load strategies from Redis, then watch for pub/sub updates.
        if let Some(url) = redis_url_opt {
            let sub_state2 = Arc::clone(&sub_state);
            agent_rt.block_on(async {
                if let Err(e) = sub_state.bid_strategy_store.load_from_redis().await {
                    tracing::warn!(error = %e, "Startup Redis strategy load failed");
                }
            });
            agent_rt.spawn(async move {
                aamp_protocol::run_strategy_subscriber(url, sub_state2).await;
            });
        }

        agent_rt.spawn(async move {
            let agent = RtbAgent::new(agent_state);
            let mut interval = tokio::time::interval(
                std::time::Duration::from_secs(300),
            );
            loop {
                tokio::select! {
                    _ = interval.tick() => {}
                    _ = tokio::signal::ctrl_c() => {
                        tracing::debug!("Agent task: shutdown signal, stopping");
                        break;
                    }
                }
                tokio::select! {
                    result = agent.run_optimization_cycle() => {
                        if let Err(e) = result {
                            tracing::warn!(error = %e, "Agent cycle failed");
                        }
                    }
                    _ = tokio::signal::ctrl_c() => {
                        tracing::debug!("Agent cycle interrupted by shutdown");
                        break;
                    }
                }
            }
        });
        // run_api (port 8081 + discovery worker) is handled by engine_dev::run().
        agent_rt.spawn(async move {
            loop {
                let now_secs = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let secs_to_midnight = 86_400 - (now_secs % 86_400);
                tokio::time::sleep(std::time::Duration::from_secs(secs_to_midnight)).await;
                for campaign_id in reset_state.budget_guard.campaign_ids() {
                    if let Err(e) = reset_state
                        .budget_guard
                        .reset_daily_budget(&campaign_id)
                        .await
                    {
                        tracing::error!(error = %e, campaign_id, "Daily budget reset failed");
                    }
                }
                tracing::info!("Daily budget reset complete");
            }
        });
        agent_rt.spawn(async move {
            let mut interval = tokio::time::interval(
                std::time::Duration::from_secs(3_600),
            );
            loop {
                interval.tick().await;
                for id in velocity_state.budget_guard.campaign_ids() {
                    velocity_state.budget_guard.reset_hourly_velocity(&id);
                }
                tracing::debug!("Hourly spend-velocity counters reset");
            }
        });
        engine_dev::run(cfg, state)?;
    }

    Ok(())
}
