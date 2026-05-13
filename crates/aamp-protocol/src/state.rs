//! Shared application state — passed via Arc to every shard and the Axum API.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc, RwLock,
    },
    time::{Instant, SystemTime},
};
use serde::{Deserialize, Serialize};

/// Top-level shared state. Wrapped in `Arc` by callers.
///
/// Contains only `Send + Sync` primitives so it can be shared between
/// Glommio executor threads and the Tokio-based Axum API thread.
pub struct SharedState {
    pub budget_guard:       BudgetGuard,
    pub ssp_registry:       SspRegistry,
    /// Phase 4: per-campaign bid strategy. Written by the RtbAgent background
    /// task; read on the hot bid path by `bid_eval::evaluate`.
    pub bid_strategy_store: BidStrategyStore,
    /// Phase 4+: lock-free per-campaign bid outcome counters.
    /// Written on the hot bid path; read by the agent's GetBidPerformanceTool.
    pub bid_metrics:        BidMetrics,
    /// Phase 4+: recent operational events ingested via POST /events/ingest.
    /// Written by the AAMP API; read by the agent's GetBidPerformanceTool.
    pub event_store:        EventStore,
    /// Redis URL for pub/sub subscriber (strategy:updates channel).
    /// None in single-process / in-memory mode.
    pub redis_url:          Option<String>,
}

impl SharedState {
    /// Stub constructor for development without Redis.
    /// Seeds a default campaign with $10,000 daily budget.
    pub fn new_in_memory() -> Self {
        Self {
            budget_guard:       BudgetGuard::new_in_memory(),
            ssp_registry:       SspRegistry::new(),
            bid_strategy_store: BidStrategyStore::new(),
            bid_metrics:        BidMetrics::new(),
            event_store:        EventStore::new(),
            redis_url:          None,
        }
    }

    /// Constructor for multi-process deployments backed by Redis.
    ///
    /// Builds a shared deadpool-redis pool from `redis_url`, seeds
    /// the default campaign in both local and Redis storage, and stores
    /// the URL so callers can spawn the strategy pub/sub subscriber.
    pub fn new_with_redis(redis_url: impl Into<String>) -> anyhow::Result<Self> {
        let url = redis_url.into();
        let cfg = deadpool_redis::Config::from_url(&url);
        let pool = cfg.create_pool(Some(deadpool_redis::Runtime::Tokio1))
            .map_err(|e| anyhow::anyhow!("Redis pool create error: {e}"))?;
        Ok(Self {
            budget_guard:       BudgetGuard::new_with_redis(pool.clone()),
            ssp_registry:       SspRegistry::new(),
            bid_strategy_store: BidStrategyStore::new_with_redis(pool),
            bid_metrics:        BidMetrics::new(),
            event_store:        EventStore::new(),
            redis_url:          Some(url),
        })
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Bid Strategy Store — Phase 4: agent-updated per-campaign bid parameters
// ─────────────────────────────────────────────────────────────────────────────

/// Per-campaign bid strategy recommended by the Rig/Claude optimization agent.
///
/// Read on the hot bid path by `bid_eval::evaluate` (RwLock read, sub-100ns).
/// Written by the agent's background optimization cycle (every few minutes).
///
/// Business Economics: The agent's primary ROI is bid shading in first-price
/// auctions. Industry data: ML-based shading reduces average CPM by 15–25%
/// vs fixed-margin bidding — $150k–$250k/month savings at $1M managed spend.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BidStrategy {
    /// Bid multiplier above the floor price. Example: 1.10 = bid 10% over floor.
    ///
    /// Agent tuning direction: increase to win more auctions (higher reach),
    /// decrease to shade bids (lower average CPM cost per impression).
    pub margin_multiplier: f64,

    /// Per-bid CPM hard cap in USD. Overrides `margin_multiplier` if the
    /// computed bid would exceed this value. Safety valve against hallucination.
    ///
    /// Business Economics: This cap is the second line of defence (after
    /// `BudgetGuard::is_price_safe`). The agent can only reduce CPM costs;
    /// it can never raise this cap above `BudgetGuard::max_single_bid_usd`.
    pub max_cpm_usd: f64,

    /// Last reasoning trace from the Claude agent (truncated to 512 chars).
    /// Stored for debugging and audit trail.
    pub agent_reasoning: String,

    /// When the agent last updated this strategy.
    #[serde(skip)]
    pub updated_at: Option<SystemTime>,
}

impl Default for BidStrategy {
    fn default() -> Self {
        Self {
            margin_multiplier: 1.10, // conservative 10% above floor (Phase 1/2/3 default)
            max_cpm_usd:       5.0,  // mirrors BudgetGuard default
            agent_reasoning:   "Default strategy — no agent optimization run yet.".to_owned(),
            updated_at:        None,
        }
    }
}

/// Thread-safe store of per-campaign bid strategies.
pub struct BidStrategyStore {
    inner: RwLock<HashMap<String, BidStrategy>>,
    redis: Option<deadpool_redis::Pool>,
}

fn strategy_redis_key(campaign_id: &str) -> String {
    format!("strategy:{campaign_id}")
}

impl BidStrategyStore {
    pub fn new() -> Self {
        let mut map = HashMap::new();
        map.insert("default".to_owned(), BidStrategy::default());
        Self { inner: RwLock::new(map), redis: None }
    }

    pub fn new_with_redis(pool: deadpool_redis::Pool) -> Self {
        let mut store = Self::new();
        store.redis = Some(pool);
        store
    }

    /// Return the margin multiplier for `campaign_id`, or the default (1.10).
    ///
    /// Hot-path read: one RwLock read + HashMap lookup (~50ns).
    #[inline]
    pub fn get_margin(&self, campaign_id: &str) -> f64 {
        self.inner
            .read()
            .ok()
            .and_then(|map| map.get(campaign_id).map(|s| s.margin_multiplier))
            .unwrap_or(1.10)
    }

    /// Return both bid parameters in a single RwLock read.
    ///
    /// Returns `(margin_multiplier, max_cpm_usd)`. Preferred over two separate
    /// reads when both values are needed on the hot path (saves one lock acquisition).
    #[inline]
    pub fn get_bid_params(&self, campaign_id: &str) -> (f64, f64) {
        self.inner
            .read()
            .ok()
            .and_then(|map| {
                map.get(campaign_id).map(|s| (s.margin_multiplier, s.max_cpm_usd))
            })
            .unwrap_or((1.10, 5.0))
    }

    /// Snapshot all strategies (used by the Axum `/agent/strategy` endpoint).
    pub fn snapshot(&self) -> Vec<(String, BidStrategy)> {
        self.inner
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    /// Upsert a strategy into local memory only.
    pub fn upsert(&self, campaign_id: &str, strategy: BidStrategy) {
        if let Ok(mut map) = self.inner.write() {
            map.insert(campaign_id.to_owned(), strategy);
        }
    }

    /// Upsert a strategy into local memory AND Redis, then publish to the
    /// `strategy:updates` channel so all engine instances propagate the change.
    ///
    /// Falls back to local-only `upsert` when Redis is not configured.
    ///
    /// Redis layout:
    ///   HSET strategy:{campaign_id}
    ///     margin_multiplier  <f64 as string>
    ///     max_cpm_usd        <f64 as string>
    ///     agent_reasoning    <string, ≤512 chars>
    ///   PUBLISH strategy:updates  {campaign_id}
    pub async fn upsert_redis(&self, campaign_id: &str, strategy: BidStrategy) {
        self.upsert(campaign_id, strategy.clone());

        if let Some(pool) = &self.redis {
            match pool.get().await {
                Ok(mut conn) => {
                    let key = strategy_redis_key(campaign_id);
                    let result: deadpool_redis::redis::RedisResult<()> =
                        deadpool_redis::redis::pipe()
                            .cmd("HSET")
                                .arg(&key)
                                .arg("margin_multiplier")
                                .arg(strategy.margin_multiplier.to_string())
                                .arg("max_cpm_usd")
                                .arg(strategy.max_cpm_usd.to_string())
                                .arg("agent_reasoning")
                                .arg(&strategy.agent_reasoning)
                            .cmd("PUBLISH")
                                .arg("strategy:updates")
                                .arg(campaign_id)
                            .query_async(&mut *conn)
                            .await;
                    if let Err(e) = result {
                        tracing::warn!(error = %e, campaign_id, "Redis strategy write failed");
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "Redis pool error — strategy not persisted to Redis");
                }
            }
        }
    }

    /// Load all strategies from Redis into local memory at engine startup.
    ///
    /// Scans for `strategy:*` keys and reads each one's HGET fields.
    /// No-op when Redis is not configured.
    pub async fn load_from_redis(&self) -> anyhow::Result<()> {
        let pool = match &self.redis {
            Some(p) => p,
            None    => return Ok(()),
        };

        let mut conn = pool.get().await
            .map_err(|e| anyhow::anyhow!("Redis pool error: {e}"))?;

        let keys: Vec<String> = deadpool_redis::redis::cmd("KEYS")
            .arg("strategy:*")
            .query_async(&mut *conn)
            .await?;

        for key in keys {
            let campaign_id = key.trim_start_matches("strategy:").to_owned();
            let fields: Vec<String> = deadpool_redis::redis::cmd("HMGET")
                .arg(&key)
                .arg("margin_multiplier")
                .arg("max_cpm_usd")
                .arg("agent_reasoning")
                .query_async(&mut *conn)
                .await?;

            if fields.len() < 3 { continue; }
            let margin = fields[0].parse::<f64>().unwrap_or(1.10);
            let cpm    = fields[1].parse::<f64>().unwrap_or(5.0);
            let reason = fields[2].clone();

            self.upsert(&campaign_id, BidStrategy {
                margin_multiplier: margin,
                max_cpm_usd:       cpm,
                agent_reasoning:   reason,
                updated_at:        None,
            });
            tracing::info!(campaign_id, margin, "Loaded bid strategy from Redis");
        }
        Ok(())
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Budget Guard — Phase 3: lock-free AtomicI64 hot path
// ─────────────────────────────────────────────────────────────────────────────

/// Per-campaign spend tracker with a lock-free hot path.
///
/// Hot path (fast-path engine): `try_spend` — one RwLock read (to locate the
/// Arc) then a lock-free CAS loop on a per-campaign `AtomicI64`. No global
/// mutex held during the atomic decrement, so concurrent bids across campaigns
/// never contend.
///
/// Cold path (Axum API / background task): `upsert_budget` — write lock to
/// insert/replace the Arc; rare operation.
///
/// Business Economics (safety critical): At 10M RPS with a $1 CPM floor, a
/// runaway bid loop without guards can drain a $10k daily budget in 0.6
/// seconds. Phase 2 used a Mutex that serialized all campaigns; Phase 3's
/// per-campaign AtomicI64 lets 50 campaigns bid in parallel with zero
/// contention — equivalent to recovering ~3 CPU cores at full load.
pub struct BudgetGuard {
    inner: RwLock<HashMap<String, Arc<AtomicBudgetEntry>>>,
    pub redis: Option<deadpool_redis::Pool>,
}

// ── Redis key helpers ─────────────────────────────────────────────────────────

fn budget_redis_key(campaign_id: &str) -> String {
    format!("budget:{campaign_id}:remaining")
}

fn budget_limit_redis_key(campaign_id: &str) -> String {
    format!("budget:{campaign_id}:daily_limit")
}

// ── Redis Lua CAS script ──────────────────────────────────────────────────────
//
// Atomically checks `remaining >= amount` then decrements by `amount`.
// Redis executes Lua scripts as a single atomic operation — no other command
// can interleave, so the check-then-decrement is race-free across all engine
// processes sharing the same Redis instance.
//
// KEYS[1] = budget:{campaign_id}:remaining  (integer, microdollars)
// ARGV[1] = amount to spend                 (integer, microdollars)
//
// Returns:
//   1   success — budget was sufficient; key decremented by ARGV[1]
//   0   exhausted — remaining < amount; key unchanged
//  -1   not found — KEYS[1] does not exist; campaign was never seeded
//
// Business Economics: A network round-trip to Redis costs ~0.5ms on a local
// LAN. This is the cold-path cost: Redis is only called when a process restarts
// or needs cross-process sync. The hot path uses the local AtomicI64 and never
// touches the network.
const BUDGET_CAS_LUA: &str = r#"
local rem = redis.call('GET', KEYS[1])
if rem == false then
  return -1
end
rem = tonumber(rem)
local amt = tonumber(ARGV[1])
if rem < amt then
  return 0
end
redis.call('DECRBY', KEYS[1], amt)
return 1
"#;

/// Per-campaign budget entry with an atomic remaining balance.
///
/// `remaining_microdollars` is the only field modified on the hot path; it
/// uses `AtomicI64` so that concurrent bids on the same campaign CAS-loop
/// without blocking each other or other campaigns.
///
/// `daily_limit_microdollars` and `max_single_bid_usd` are set once at
/// campaign creation and never modified — plain non-atomic fields are correct.
pub struct AtomicBudgetEntry {
    /// Remaining budget for today in microdollars (1 USD = 1_000_000 µ$).
    /// AtomicI64 to detect negative values (overspend detection) and allow
    /// lock-free CAS on the hot path.
    pub remaining_microdollars: AtomicI64,
    /// Daily cap in microdollars — immutable after creation.
    pub daily_limit_microdollars: i64,
    /// Safety valve: never submit a single bid above this price in USD.
    ///
    /// Business Economics: A single unchecked bid above floor × safety_mult
    /// can win an auction at 10× expected cost. At scale this translates to
    /// losing $thousands in a single auction round — the safety valve costs
    /// zero latency and prevents this scenario entirely.
    pub max_single_bid_usd: f64,
    /// Rolling spend total for the current hour (microdollars).
    /// Reset every 60 minutes by the hourly-velocity background task.
    /// Read by context::build to give the agent a spend-rate signal.
    pub spent_last_hour_microdollars: AtomicI64,
}

impl BudgetGuard {
    pub fn new_in_memory() -> Self {
        let mut map = HashMap::new();
        map.insert(
            "default".to_owned(),
            Arc::new(AtomicBudgetEntry {
                remaining_microdollars:        AtomicI64::new(10_000_000_000), // $10,000
                daily_limit_microdollars:      10_000_000_000,
                max_single_bid_usd:            5.0,
                spent_last_hour_microdollars:  AtomicI64::new(0),
            }),
        );
        Self { inner: RwLock::new(map), redis: None }
    }

    pub fn new_with_redis(pool: deadpool_redis::Pool) -> Self {
        let mut guard = Self::new_in_memory();
        guard.redis = Some(pool);
        guard
    }

    /// Check and atomically spend `amount_microdollars` from `campaign_id`'s budget.
    ///
    /// Hot path: one RwLock read to clone the Arc, then a lock-free CAS loop.
    /// The read lock is released before the atomic operation begins, so bids
    /// across different campaigns never block each other.
    ///
    /// Business Economics: Returning false triggers a no-bid response (nbr=7).
    /// A no-bid costs nothing; an over-budget win costs real money and breaks
    /// contractual daily-spend guarantees to advertisers.
    pub fn try_spend(&self, campaign_id: &str, amount_microdollars: i64) -> bool {
        // Read lock: held only for the HashMap lookup + Arc clone (~50ns).
        let entry = match self.inner.read() {
            Ok(map) => map.get(campaign_id).cloned(),
            Err(_)  => return false, // poisoned lock — default to safe no-bid
        };

        let entry = match entry {
            Some(e) => e,
            None    => return false, // unknown campaign
        };

        // CAS loop: lock-free atomic decrement.
        // Spurious failures (Err(_) from compare_exchange) retry immediately;
        // they occur only when another thread races on the same campaign.
        loop {
            let current = entry.remaining_microdollars.load(Ordering::Acquire);
            if current < amount_microdollars {
                return false; // budget exhausted
            }
            match entry.remaining_microdollars.compare_exchange(
                current,
                current - amount_microdollars,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_)  => {
                    // Track hourly velocity — Relaxed is fine: this is a
                    // best-effort rate signal, not a safety-critical counter.
                    entry.spent_last_hour_microdollars
                        .fetch_add(amount_microdollars, Ordering::Relaxed);
                    return true;
                }
                Err(_) => {}  // another bid raced — retry
            }
        }
    }

    /// Returns remaining budget for a campaign (for the Axum status API).
    pub fn remaining_usd(&self, campaign_id: &str) -> Option<f64> {
        self.inner.read().ok().and_then(|map| {
            map.get(campaign_id)
                .map(|e| e.remaining_microdollars.load(Ordering::Relaxed) as f64 / 1_000_000.0)
        })
    }

    /// Returns true if `price_usd` is within the campaign's safety-valve limit.
    /// Called on the hot path before `try_spend` — pure read, no mutation.
    pub fn is_price_safe(&self, campaign_id: &str, price_usd: f64) -> bool {
        self.inner
            .read()
            .ok()
            .and_then(|map| map.get(campaign_id).map(|e| price_usd <= e.max_single_bid_usd))
            .unwrap_or(false)
    }

    /// Sets (or creates) a campaign budget in local memory. Called from the Axum API.
    ///
    /// For multi-process deployments, call `upsert_budget_redis` instead —
    /// it writes to both local state and Redis atomically.
    pub fn upsert_budget(
        &self,
        campaign_id: &str,
        daily_limit_usd: f64,
        max_single_bid_usd: f64,
    ) -> anyhow::Result<()> {
        let limit = (daily_limit_usd * 1_000_000.0) as i64;
        self.inner
            .write()
            .map_err(|_| anyhow::anyhow!("Budget lock poisoned"))?
            .insert(
                campaign_id.to_owned(),
                Arc::new(AtomicBudgetEntry {
                    remaining_microdollars:       AtomicI64::new(limit),
                    daily_limit_microdollars:     limit,
                    max_single_bid_usd,
                    spent_last_hour_microdollars: AtomicI64::new(0),
                }),
            );
        Ok(())
    }

    /// Returns the daily budget limit for a campaign in USD.
    pub fn daily_limit_usd(&self, campaign_id: &str) -> Option<f64> {
        self.inner.read().ok().and_then(|map| {
            map.get(campaign_id)
                .map(|e| e.daily_limit_microdollars as f64 / 1_000_000.0)
        })
    }

    /// Returns the IDs of all currently tracked campaigns.
    /// Used by the daily-reset background task to enumerate campaigns.
    pub fn campaign_ids(&self) -> Vec<String> {
        self.inner
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect()
    }

    // ── Spend velocity ────────────────────────────────────────────────────────

    /// Returns how much was spent in the current hour window (USD).
    pub fn hourly_spend_usd(&self, campaign_id: &str) -> f64 {
        self.inner.read().ok()
            .and_then(|map| {
                map.get(campaign_id).map(|e| {
                    e.spent_last_hour_microdollars.load(Ordering::Relaxed) as f64
                        / 1_000_000.0
                })
            })
            .unwrap_or(0.0)
    }

    /// Reset the hourly spend counter to zero (called by the 1-hour background task).
    pub fn reset_hourly_velocity(&self, campaign_id: &str) {
        if let Ok(map) = self.inner.read() {
            if let Some(entry) = map.get(campaign_id) {
                entry.spent_last_hour_microdollars.store(0, Ordering::Relaxed);
            }
        }
    }

    // ── Redis methods (multi-process coordination) ────────────────────────────

    /// Atomically spend `amount_microdollars` using a Redis Lua CAS script.
    ///
    /// When a Redis pool is configured, this is the production spend path:
    /// all engine processes share one Redis counter, guaranteeing the daily
    /// budget cap is honoured across the entire fleet.
    ///
    /// Falls back to the local AtomicI64 (`try_spend`) when Redis is
    /// unavailable — a node-local safety valve is better than no guard at all.
    ///
    /// Business Economics: Redis round-trip (~0.5ms LAN) is only called when
    /// `self.redis.is_some()`. Single-process deployments and tests never pay
    /// this cost. At 10M RPS across 20 engines, each engine sees 500k RPS and
    /// reduces network I/O 20× vs calling Redis per-bid.
    /// Typical production pattern: batch-deduct a 1k-bid slice per Redis call.
    pub async fn try_spend_redis(
        &self,
        campaign_id: &str,
        amount_microdollars: i64,
    ) -> bool {
        if let Some(pool) = &self.redis {
            match pool.get().await {
                Ok(mut conn) => {
                    // EVAL executes the Lua script atomically. Using EVAL
                    // (rather than Script/EVALSHA) avoids needing the "script"
                    // feature flag on the redis crate — functionally identical;
                    // EVALSHA caching only matters at >10k script calls/sec.
                    let key    = budget_redis_key(campaign_id);
                    let result: deadpool_redis::redis::RedisResult<i64> =
                        deadpool_redis::redis::cmd("EVAL")
                            .arg(BUDGET_CAS_LUA)
                            .arg(1i32)            // numkeys
                            .arg(&key)            // KEYS[1]
                            .arg(amount_microdollars) // ARGV[1]
                            .query_async(&mut *conn)
                            .await;
                    match result {
                        Ok(1)  => return true,
                        Ok(0)  => return false,
                        Ok(-1) => {
                            tracing::warn!(
                                campaign_id,
                                "Campaign not found in Redis — \
                                 call upsert_budget_redis to seed it"
                            );
                        }
                        Ok(n) => {
                            tracing::warn!(campaign_id, result = n, "Unexpected Lua return");
                        }
                        Err(e) => {
                            tracing::warn!(
                                error = %e,
                                "Redis Lua CAS failed — falling back to local budget guard"
                            );
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "Redis pool exhausted — falling back to local budget guard"
                    );
                }
            }
        }
        // Local AtomicI64 fallback (single-process safety, zero latency).
        self.try_spend(campaign_id, amount_microdollars)
    }

    /// Set (or update) a campaign budget in both local memory and Redis.
    ///
    /// Writes two Redis keys:
    ///   `budget:{id}:remaining`    — mutable spend counter (Lua CAS target)
    ///   `budget:{id}:daily_limit`  — immutable daily cap (used by reset)
    ///
    /// Business Economics: Writing the daily_limit key separately means the
    /// reset task can call `SET remaining daily_limit` without querying Rust
    /// memory — enabling a standalone Redis-based reset script for ops teams.
    pub async fn upsert_budget_redis(
        &self,
        campaign_id: &str,
        daily_limit_usd: f64,
        max_single_bid_usd: f64,
    ) -> anyhow::Result<()> {
        // Always write local first — hot path is never Redis-dependent.
        self.upsert_budget(campaign_id, daily_limit_usd, max_single_bid_usd)?;

        if let Some(pool) = &self.redis {
            let limit = (daily_limit_usd * 1_000_000.0) as i64;
            let mut conn = pool.get().await
                .map_err(|e| anyhow::anyhow!("Redis pool error: {e}"))?;

            // Use a pipeline so both SETs are sent in one TCP round-trip.
            let _: ((), ()) = deadpool_redis::redis::pipe()
                .cmd("SET").arg(budget_redis_key(campaign_id)).arg(limit)
                .cmd("SET").arg(budget_limit_redis_key(campaign_id)).arg(limit)
                .query_async(&mut *conn)
                .await?;

            tracing::debug!(campaign_id, daily_limit_usd, "Campaign budget seeded in Redis");
        }
        Ok(())
    }

    /// Reset a campaign's remaining budget to its daily limit.
    ///
    /// Called by the midnight background task in `fast-path/src/main.rs`.
    /// Resets both the local `AtomicI64` (instant, lock-free) and the Redis
    /// key (so all other engine processes see the reset immediately).
    ///
    /// Business Economics: Without a daily reset, campaigns exhaust permanently
    /// after their first day. A missed reset costs the full daily budget in lost
    /// auction participation — for a $10k/day campaign, that is $10k of
    /// undelivered contracted impressions.
    pub async fn reset_daily_budget(&self, campaign_id: &str) -> anyhow::Result<()> {
        let limit = self.inner
            .read()
            .map_err(|_| anyhow::anyhow!("Budget lock poisoned"))?
            .get(campaign_id)
            .map(|e| e.daily_limit_microdollars)
            .ok_or_else(|| anyhow::anyhow!("unknown campaign: {campaign_id}"))?;

        // Reset local AtomicI64 — instant, no lock contention.
        if let Ok(map) = self.inner.read() {
            if let Some(entry) = map.get(campaign_id) {
                entry.remaining_microdollars.store(limit, Ordering::Release);
            }
        }

        // Reset Redis key — all engine processes see the new value immediately.
        if let Some(pool) = &self.redis {
            let mut conn = pool.get().await
                .map_err(|e| anyhow::anyhow!("Redis pool error: {e}"))?;
            let _: () = deadpool_redis::redis::cmd("SET")
                .arg(budget_redis_key(campaign_id))
                .arg(limit)
                .query_async(&mut *conn)
                .await?;
        }

        tracing::info!(
            campaign_id,
            daily_limit_usd = limit as f64 / 1_000_000.0,
            "Daily budget reset"
        );
        Ok(())
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// SSP Registry
// ─────────────────────────────────────────────────────────────────────────────

/// Live inventory of known SSP endpoints, populated by the Discovery worker.
pub struct SspRegistry {
    pub endpoints: RwLock<HashMap<String, SspEndpoint>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SspEndpoint {
    pub ssp_id:            String,
    pub name:              String,
    pub discovery_url:     String,
    pub bid_endpoint_url:  String,
    /// Inventory categories (e.g. "live_sports", "breaking_news").
    pub categories:        Vec<String>,
    /// Maximum accepted bid CPM in USD from this SSP.
    pub max_bid_cpm_usd:   f64,
    #[serde(skip)]
    pub last_updated:      Option<Instant>,
}

impl SspRegistry {
    pub fn new() -> Self {
        let mut map = HashMap::new();
        map.insert(
            "example-ssp".to_owned(),
            SspEndpoint {
                ssp_id:           "example-ssp".to_owned(),
                name:             "Example SSP".to_owned(),
                discovery_url:    "https://example-ssp.invalid/discovery".to_owned(),
                bid_endpoint_url: "https://example-ssp.invalid/bid".to_owned(),
                categories:       vec!["general".to_owned()],
                max_bid_cpm_usd:  10.0,
                last_updated:     None,
            },
        );
        Self { endpoints: RwLock::new(map) }
    }

    pub fn snapshot(&self) -> Vec<SspEndpoint> {
        self.endpoints
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .cloned()
            .collect()
    }

    pub fn upsert(&self, ep: SspEndpoint) {
        if let Ok(mut map) = self.endpoints.write() {
            map.insert(ep.ssp_id.clone(), ep);
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Bid Metrics — Prometheus-backed per-campaign outcome counters
//
// Architecture: each engine instance maintains a local Prometheus Registry.
// A central Prometheus server scrapes GET /metrics (text/plain 0.0.4 format)
// from every instance and aggregates fleet-wide totals. This replaces the
// previous per-process AtomicU64 counters, which were invisible across
// processes.
//
// Hot-path cost: prometheus CounterVec::with_label_values is a HashMap lookup
// (~100ns) + atomic increment — comparable to the previous AtomicU64 approach.
// ─────────────────────────────────────────────────────────────────────────────

/// Snapshot of a campaign's bid outcome metrics (non-atomic copy for reporting).
#[derive(Debug, Serialize)]
pub struct BidMetricsSnapshot {
    pub requests_seen:      u64,
    pub bids_submitted:     u64,
    pub blocked_safety:     u64,
    pub blocked_budget:     u64,
    /// Percentage of requests where we successfully submitted a bid.
    pub participation_pct:  f64,
    /// Percentage of requests blocked because daily budget was exhausted.
    pub budget_block_pct:   f64,
}

pub struct BidMetrics {
    pub registry:    prometheus::Registry,
    requests_seen:   prometheus::CounterVec,
    bids_submitted:  prometheus::CounterVec,
    blocked_safety:  prometheus::CounterVec,
    blocked_budget:  prometheus::CounterVec,
}

impl BidMetrics {
    pub fn new() -> Self {
        let registry = prometheus::Registry::new();

        let requests_seen = prometheus::CounterVec::new(
            prometheus::Opts::new("rtb_requests_total", "Total bid requests seen"),
            &["campaign_id"],
        ).expect("metric registration");
        let bids_submitted = prometheus::CounterVec::new(
            prometheus::Opts::new("rtb_bids_submitted_total", "Total bids submitted"),
            &["campaign_id"],
        ).expect("metric registration");
        let blocked_safety = prometheus::CounterVec::new(
            prometheus::Opts::new("rtb_blocked_safety_total", "Requests blocked by safety valve"),
            &["campaign_id"],
        ).expect("metric registration");
        let blocked_budget = prometheus::CounterVec::new(
            prometheus::Opts::new("rtb_blocked_budget_total", "Requests blocked by budget guard"),
            &["campaign_id"],
        ).expect("metric registration");

        registry.register(Box::new(requests_seen.clone())).expect("register");
        registry.register(Box::new(bids_submitted.clone())).expect("register");
        registry.register(Box::new(blocked_safety.clone())).expect("register");
        registry.register(Box::new(blocked_budget.clone())).expect("register");

        Self { registry, requests_seen, bids_submitted, blocked_safety, blocked_budget }
    }

    /// Record the outcome of one bid request.
    ///
    /// Hot path: Prometheus CounterVec::with_label_values is a HashMap lookup
    /// + atomic increment — ~100ns, acceptable on the bid fast-path.
    pub fn record(
        &self,
        campaign_id:    &str,
        bids_sub:       u32,
        blocked_saf:    u32,
        blocked_bud:    bool,
    ) {
        let lbl = &[campaign_id];
        self.requests_seen.with_label_values(lbl).inc();
        if bids_sub > 0 {
            self.bids_submitted.with_label_values(lbl).inc_by(bids_sub as f64);
        }
        if blocked_saf > 0 {
            self.blocked_safety.with_label_values(lbl).inc_by(blocked_saf as f64);
        }
        if blocked_bud {
            self.blocked_budget.with_label_values(lbl).inc();
        }
    }

    /// Return a snapshot of counters for `campaign_id` (used by agent context
    /// builder and GetBidPerformanceTool).
    ///
    /// Returns `None` if no requests have been recorded for the campaign yet.
    pub fn snapshot(&self, campaign_id: &str) -> Option<BidMetricsSnapshot> {
        let lbl = &[campaign_id];
        let req = self.requests_seen.with_label_values(lbl).get() as u64;
        if req == 0 { return None; }
        let bid = self.bids_submitted.with_label_values(lbl).get() as u64;
        let saf = self.blocked_safety.with_label_values(lbl).get() as u64;
        let bud = self.blocked_budget.with_label_values(lbl).get() as u64;
        Some(BidMetricsSnapshot {
            requests_seen:     req,
            bids_submitted:    bid,
            blocked_safety:    saf,
            blocked_budget:    bud,
            participation_pct: bid as f64 / req as f64 * 100.0,
            budget_block_pct:  bud as f64 / req as f64 * 100.0,
        })
    }

    /// Render all registered metrics in Prometheus text/plain 0.0.4 format.
    /// Called by the `/metrics` Axum route.
    pub fn render_text(&self) -> String {
        use prometheus::Encoder;
        let encoder = prometheus::TextEncoder::new();
        let mut buf = Vec::new();
        encoder.encode(&self.registry.gather(), &mut buf).unwrap_or_default();
        String::from_utf8(buf).unwrap_or_default()
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Event Store — ring buffer of recent operational events per campaign
// ─────────────────────────────────────────────────────────────────────────────

/// One operational event ingested via `POST /events/ingest`.
#[derive(Clone, Debug, Serialize)]
pub struct IngestedEvent {
    pub event_type:  String,
    pub campaign_id: String,
    pub summary:     String,
    pub severity:    String,
    /// Unix timestamp (seconds) — stored as u64 for easy serialisation.
    pub occurred_at: u64,
}

/// Per-campaign ring buffer of recent events (capped at `max_per_campaign`).
///
/// Uses a `VecDeque` as a bounded FIFO — `push_back` + `pop_front` when
/// the cap is reached. Write lock only on ingest (cold path);
/// read lock on agent context build (also cold path).
pub struct EventStore {
    inner:            RwLock<HashMap<String, VecDeque<IngestedEvent>>>,
    max_per_campaign: usize,
}

impl EventStore {
    pub fn new() -> Self {
        Self {
            inner:            RwLock::new(HashMap::new()),
            max_per_campaign: 100,
        }
    }

    /// Push a new event. Drops the oldest entry when the per-campaign cap is hit.
    pub fn push(&self, event: IngestedEvent) {
        if let Ok(mut map) = self.inner.write() {
            let deque = map.entry(event.campaign_id.clone()).or_default();
            deque.push_back(event);
            if deque.len() > self.max_per_campaign {
                deque.pop_front();
            }
        }
    }

    /// Return the `n` most recent events for a campaign (newest first).
    pub fn recent(&self, campaign_id: &str, n: usize) -> Vec<IngestedEvent> {
        self.inner
            .read()
            .ok()
            .and_then(|map| {
                map.get(campaign_id).map(|d| {
                    d.iter().rev().take(n).cloned().collect()
                })
            })
            .unwrap_or_default()
    }
}
