//! Rig-based LLM agent for bid-strategy optimisation — Phase 4 implementation.
//!
//! Architecture:
//!   RtbAgent runs as a background Tokio task (one per engine process).
//!   It calls Claude every few minutes via the rig-core Anthropic client.
//!   Claude can call three MCP-style tools:
//!     check_budget       — read remaining daily spend for a campaign
//!     get_ssp_inventory  — list available SSPs and their CPM ceilings
//!     set_bid_strategy   — update margin_multiplier and max_cpm_usd
//!
//!   Results are written to `SharedState::bid_strategy_store`, which is read
//!   on the hot bid path by `bid_eval::evaluate` with a 50ns RwLock read.
//!   The agent NEVER runs on the hot path — it only updates shared state.
//!
//! Business Economics: The primary ROI is first-price auction bid shading.
//! Industry data shows ML-based shading reduces CPM costs by 15–25% versus
//! naive floor×1.10 bidding — $150k–$250k/month savings at $1M managed spend.
//! At claude-sonnet-4-6 pricing (~$3/MTok), a 500-token optimization cycle
//! costs ~$0.002. At 288 cycles/day that is $0.58/day — a 260,000× ROI.

pub mod context;
pub mod tools;

use std::sync::Arc;
use rig::client::{CompletionClient, ProviderClient};
use rig::providers::anthropic;
use rig::completion::Prompt;
use aamp_protocol::state::SharedState;

const PREAMBLE: &str = "\
You are the bid optimization agent for an RTB (Real-Time Bidding) advertising engine \
running at ~10M requests per second. Your goal is to maximize campaign ROI by \
optimizing bid shading in first-price auctions.

You have four tools:
- get_bid_performance: participation rate, budget-block rate, hourly spend, daily pace, \
  and recent events. Call this FIRST each cycle to observe the effect of prior changes.
- check_budget: remaining daily balance for a campaign.
- get_ssp_inventory: available SSPs and their CPM ceilings.
- set_bid_strategy: update margin_multiplier and max_cpm_usd for a campaign.

Decision rules:
1. In first-price auctions (>80% of programmatic inventory), winning at exactly your \
   value beats both overbidding (wasted margin) and underbidding (lost impressions).
2. If budget_block_pct > 20%: the campaign is over-pacing. Shade bids \
   (lower margin_multiplier) to slow spend and extend daily reach.
3. If participation_pct < 60% and budget is healthy: margins may be too low. \
   Raise margin_multiplier slightly to win more impressions.
4. If daily_pace_usd > daily budget: aggressive shade needed immediately.
5. If daily_pace_usd < 50% of daily budget and it's past noon: consider raising margin.
6. Never set margin_multiplier below 0.90 or above 1.50.
7. Always call set_bid_strategy at the end, even for small adjustments.
8. Reasoning field must be 2–3 sentences max (≤280 chars). \
   Format: (1) key signal observed, (2) decision and why, (3) what to watch next cycle. \
   Example: \"Participation 94%, budget healthy ($9,847 remaining). \
   Raising margin 1.10→1.08 to win more high-value auctions. \
   Will monitor budget-block rate next cycle.\"";

/// The Rig-based bid optimization agent.
///
/// Instantiate with `RtbAgent::new(Arc::clone(&state))` and spawn
/// `agent.run_optimization_cycle()` in a recurring Tokio task.
pub struct RtbAgent {
    state: Arc<SharedState>,
}

impl RtbAgent {
    pub fn new(state: Arc<SharedState>) -> Self {
        Self { state }
    }

    /// Run one optimization cycle: build context, call Claude with tools,
    /// and let Claude update bid strategies via `set_bid_strategy`.
    ///
    /// Designed to be called every 5 minutes from a background Tokio task.
    /// If `ANTHROPIC_API_KEY` is not set, returns immediately with a warning.
    ///
    /// Business Economics: Each cycle costs ~$0.002 at 500 tokens. At 288
    /// cycles/day the total LLM cost is ~$0.58/day. A single 1% CPM improvement
    /// on $10k/day managed spend saves $100/day — a 172× daily ROI.
    pub async fn run_optimization_cycle(&self) -> anyhow::Result<()> {
        if std::env::var("ANTHROPIC_API_KEY").is_err() {
            tracing::debug!("ANTHROPIC_API_KEY not set — skipping optimization cycle");
            return Ok(());
        }

        let client = anthropic::Client::from_env();

        let agent = client
            .agent(anthropic::completion::CLAUDE_SONNET_4_6)
            .preamble(PREAMBLE)
            // Each cycle: get_bid_performance + up to 2 optional reads
            // + set_bid_strategy = 4 tool calls max. 10 gives headroom.
            .default_max_turns(10)
            .tool(tools::GetBidPerformanceTool {
                state: Arc::clone(&self.state),
            })
            .tool(tools::CheckBudgetTool {
                state: Arc::clone(&self.state),
            })
            .tool(tools::GetSspInventoryTool {
                state: Arc::clone(&self.state),
            })
            .tool(tools::SetBidStrategyTool {
                state: Arc::clone(&self.state),
            })
            .build();

        let context = context::build(&self.state);

        tracing::debug!(context_len = context.len(), "Running agent optimization cycle");

        let response = agent.prompt(&context).await?;

        tracing::info!(
            response_len = response.len(),
            "Agent optimization cycle complete"
        );

        Ok(())
    }

}
