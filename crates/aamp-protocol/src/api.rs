//! Axum HTTP API — AAMP Negotiation + Authorization pillars.
//!
//! Routes:
//!   GET  /health                — liveness probe
//!   GET  /metrics               — Prometheus text/plain metrics for scraping
//!   GET  /ssp/registry          — current SSP inventory snapshot
//!   POST /budget/set            — set / update campaign daily budget
//!   GET  /budget/{campaign_id}  — query remaining budget
//!   POST /negotiate/deal        — Smart Contract deal setup with SSPs
//!   POST /events/ingest         — log-ingestion endpoint (summarised events)
//!   GET  /agent/strategy        — snapshot of all per-campaign bid strategies
//!   POST /agent/optimize        — trigger one agent optimization cycle (queued)

use std::sync::Arc;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};

use crate::state::{BidStrategy, IngestedEvent, SharedState, SspEndpoint};

pub type AppState = Arc<SharedState>;

/// Builds the Axum router with all AAMP routes.
pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/health",                    get(health))
        .route("/metrics",                   get(metrics))
        .route("/ssp/registry",              get(get_ssp_registry))
        .route("/budget/set",                post(set_budget))
        .route("/budget/{campaign_id}",       get(get_budget))
        .route("/negotiate/deal",            post(negotiate_deal))
        .route("/events/ingest",             post(ingest_event))
        .route("/agent/strategy",            get(get_agent_strategy))
        .route("/agent/optimize",            post(trigger_agent_optimize))
        .with_state(state)
}

// ── Health ────────────────────────────────────────────────────────────────────

async fn health() -> impl IntoResponse {
    (StatusCode::OK, Json(serde_json::json!({ "status": "ok" })))
}

// ── Prometheus Metrics ────────────────────────────────────────────────────────

async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    let body = state.bid_metrics.render_text();
    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}

// ── SSP Registry ──────────────────────────────────────────────────────────────

async fn get_ssp_registry(State(state): State<AppState>) -> impl IntoResponse {
    let endpoints: Vec<SspEndpoint> = state.ssp_registry.snapshot();
    Json(endpoints)
}

// ── Budget Management ─────────────────────────────────────────────────────────

/// Request body for POST /budget/set
#[derive(Deserialize)]
struct SetBudgetRequest {
    campaign_id:       String,
    /// Daily budget in USD.
    daily_limit_usd:   f64,
    /// Safety valve: maximum CPM bid price in USD for this campaign.
    ///
    /// Business Economics: If the AI agent hallucinates and suggests a $10
    /// bid instead of $1, this field ensures the safety valve blocks it
    /// immediately — before the bid reaches the SSP and is accepted.
    max_single_bid_usd: f64,
}

async fn set_budget(
    State(state): State<AppState>,
    Json(req):    Json<SetBudgetRequest>,
) -> impl IntoResponse {
    // upsert_budget_redis writes local memory AND Redis atomically, then all
    // engine instances pick up the change via the daily-reset Redis path.
    // upsert_budget (local-only) was the prior call — multi-engine fleets would
    // see divergent budget counters, allowing n_nodes × daily_limit total spend.
    match state.budget_guard.upsert_budget_redis(
        &req.campaign_id,
        req.daily_limit_usd,
        req.max_single_bid_usd,
    ).await {
        Ok(()) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "campaign_id": req.campaign_id,
                "daily_limit_usd": req.daily_limit_usd,
                "status": "set",
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn get_budget(
    State(state):   State<AppState>,
    Path(campaign): Path<String>,
) -> impl IntoResponse {
    match state.budget_guard.remaining_usd(&campaign) {
        Some(remaining) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "campaign_id": campaign,
                "remaining_usd": remaining,
            })),
        ),
        None => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "unknown campaign" })),
        ),
    }
}

// ── Smart Contract Negotiation ────────────────────────────────────────────────

/// Request body for POST /negotiate/deal
#[derive(Deserialize)]
#[allow(dead_code)] // Phase 4: all fields will be consumed by the agent MCP tool
struct NegotiateDealRequest {
    ssp_id:           String,
    /// Target inventory categories (e.g. ["live_sports"]).
    target_categories: Vec<String>,
    /// Maximum CPM the buyer is willing to pay under this deal.
    max_deal_cpm_usd:  f64,
    /// Minimum guaranteed daily impressions.
    min_daily_imps:    u64,
}

#[derive(Serialize)]
struct NegotiateDealResponse {
    deal_id:    String,
    status:     String,
    ssp_id:     String,
    agreed_cpm: Option<f64>,
}

/// Stub implementation — Phase 4 will wire this to the agent's MCP tool
/// that executes webhook-based SSP negotiations autonomously.
///
/// Business Economics: Programmatic deal-making via Smart Contracts reduces
/// the human negotiation cycle from days to milliseconds. A $10 CPM deal on
/// live sports inventory (vs $2 open auction) with guaranteed inventory
/// translates directly to predictable, premium revenue.
async fn negotiate_deal(
    State(_state): State<AppState>,
    Json(req):     Json<NegotiateDealRequest>,
) -> impl IntoResponse {
    tracing::info!(
        ssp_id   = %req.ssp_id,
        max_cpm  = req.max_deal_cpm_usd,
        "Deal negotiation request received (Phase 4: agent webhook execution)"
    );
    Json(NegotiateDealResponse {
        deal_id:    format!("deal-{}", uuid_v4_string()),
        status:     "pending_phase4_agent_execution".to_owned(),
        ssp_id:     req.ssp_id,
        agreed_cpm: None,
    })
}

// ── Log Ingestion ─────────────────────────────────────────────────────────────

/// Summarised event from the fast-path (e.g. "Rule 45 Failed: CTR 0.2%").
///
/// Business Economics: Feeding summarised events (not raw 50-campaign logs)
/// to the LLM agent keeps inference costs low: a raw log dump might use
/// 50k tokens, while a summarised event uses ~50 tokens — a 1000× cost
/// reduction per feedback cycle.
#[derive(Deserialize)]
struct IngestEventRequest {
    event_type:  String,
    campaign_id: String,
    summary:     String,
    severity:    Option<String>,
}

async fn ingest_event(
    State(state): State<AppState>,
    Json(req):    Json<IngestEventRequest>,
) -> impl IntoResponse {
    let severity = req.severity.as_deref().unwrap_or("info").to_owned();
    tracing::info!(
        event_type  = %req.event_type,
        campaign_id = %req.campaign_id,
        summary     = %req.summary,
        severity    = %severity,
        "Event ingested"
    );
    // Persist to the in-memory event store so the agent can query it via
    // GetBidPerformanceTool on the next optimization cycle.
    let occurred_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    state.event_store.push(IngestedEvent {
        event_type:  req.event_type,
        campaign_id: req.campaign_id,
        summary:     req.summary,
        severity,
        occurred_at,
    });
    StatusCode::ACCEPTED
}

// ── Agent Management ──────────────────────────────────────────────────────────

/// Response body for GET /agent/strategy
#[derive(Serialize)]
struct AgentStrategyEntry {
    campaign_id:       String,
    margin_multiplier: f64,
    max_cpm_usd:       f64,
    agent_reasoning:   String,
    updated_at_unix:   Option<u64>,
}

impl From<(String, BidStrategy)> for AgentStrategyEntry {
    fn from((campaign_id, s): (String, BidStrategy)) -> Self {
        let updated_at_unix = s.updated_at.and_then(|t| {
            t.duration_since(std::time::UNIX_EPOCH).ok().map(|d| d.as_secs())
        });
        Self {
            campaign_id,
            margin_multiplier: s.margin_multiplier,
            max_cpm_usd:       s.max_cpm_usd,
            agent_reasoning:   s.agent_reasoning,
            updated_at_unix,
        }
    }
}

/// Returns a snapshot of all per-campaign bid strategies currently stored.
///
/// Useful for observing what the agent has decided and verifying that the
/// optimization cycle is running.
async fn get_agent_strategy(State(state): State<AppState>) -> impl IntoResponse {
    let entries: Vec<AgentStrategyEntry> = state
        .bid_strategy_store
        .snapshot()
        .into_iter()
        .map(AgentStrategyEntry::from)
        .collect();
    Json(entries)
}

/// Stub trigger for a manual agent optimization cycle.
///
/// Phase 4: The actual cycle runs automatically every 5 minutes in the
/// background task. This endpoint queues an out-of-band cycle for operators
/// who want to force an immediate re-evaluation (e.g. after a budget change).
///
/// Business Economics: Forcing a re-evaluation after a large budget top-up
/// lets the agent quickly shift from conservative to aggressive shading,
/// recovering win rate within a single cycle rather than waiting 5 minutes.
async fn trigger_agent_optimize(State(_state): State<AppState>) -> impl IntoResponse {
    tracing::info!("Manual agent optimization trigger received");
    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "status": "queued",
            "message": "Optimization cycle will run within the next 5-minute interval. \
                        Phase 4 background task is responsible for execution."
        })),
    )
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn uuid_v4_string() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    // Minimal UUID-like ID without pulling uuid crate into aamp-protocol.
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    format!("{:08x}", t)
}
