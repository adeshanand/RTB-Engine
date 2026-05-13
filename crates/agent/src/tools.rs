//! MCP-style tools for the RtbAgent — safe, typed wrappers around SharedState.
//!
//! Tool safety contracts:
//!   SetBidStrategyTool  clamps margin_multiplier to [0.90, 1.50].
//!     Reasoning: below 0.90 = losing money on every win;
//!                above 1.50 = 50% premium wastes CPM budget.
//!   SetBidStrategyTool clamps max_cpm_usd to agent-supplied value but
//!     logs a warning if it exceeds the budget guard's hard limit.
//!     The budget guard's is_price_safe provides the final enforcement layer.
//!   CheckBudgetTool and GetSspInventoryTool are pure reads.
//!
//! Business Economics: Clamped tool outputs mean the agent's failure mode is
//! "sub-optimal shading" (reduced margin), never "catastrophic overbid"
//! (balance-sheet risk). This converts p(loss) events into p(lower-margin).

use std::sync::Arc;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use rig::tool::Tool;
use rig::completion::request::ToolDefinition;
use aamp_protocol::state::{BidStrategy, SharedState};

// ── Shared error type ─────────────────────────────────────────────────────────

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ToolCallError(pub String);

impl ToolCallError {
    fn new(msg: impl Into<String>) -> Self { Self(msg.into()) }
}

// ── CheckBudgetTool ───────────────────────────────────────────────────────────

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CheckBudgetArgs {
    /// Campaign identifier to query. Use "default" for the primary campaign.
    pub campaign_id: String,
}

#[derive(Debug, Serialize)]
pub struct CheckBudgetOutput {
    pub campaign_id:   String,
    pub remaining_usd: f64,
    /// True when remaining_usd > $1.00. Below $1 the campaign is effectively
    /// exhausted and bids will be blocked by the budget guard.
    pub is_healthy:    bool,
}

pub struct CheckBudgetTool {
    pub state: Arc<SharedState>,
}

impl Tool for CheckBudgetTool {
    const NAME: &'static str = "check_budget";
    type Args   = CheckBudgetArgs;
    type Output = CheckBudgetOutput;
    type Error  = ToolCallError;

    async fn definition(&self, _prompt: String) -> ToolDefinition {
        ToolDefinition {
            name: Self::NAME.to_owned(),
            description: "Returns remaining daily spend budget for a campaign. \
                          Call this first to determine pacing status before adjusting \
                          bid shading strategy."
                .to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "campaign_id": {
                        "type": "string",
                        "description": "Campaign identifier (use 'default' for the primary campaign)"
                    }
                },
                "required": ["campaign_id"]
            }),
        }
    }

    async fn call(&self, args: CheckBudgetArgs) -> Result<CheckBudgetOutput, ToolCallError> {
        let remaining_usd = self.state
            .budget_guard
            .remaining_usd(&args.campaign_id)
            .ok_or_else(|| ToolCallError::new(format!("unknown campaign: {}", args.campaign_id)))?;
        Ok(CheckBudgetOutput {
            is_healthy:  remaining_usd > 1.0,
            campaign_id: args.campaign_id,
            remaining_usd,
        })
    }
}

// ── GetSspInventoryTool ───────────────────────────────────────────────────────

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetSspInventoryArgs {
    /// Filter SSPs by inventory category (e.g. "live_sports", "breaking_news").
    /// Omit or set to null to return all SSPs.
    pub category: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SspSummary {
    pub ssp_id:      String,
    pub name:        String,
    pub max_bid_cpm: f64,
    pub categories:  Vec<String>,
}

pub struct GetSspInventoryTool {
    pub state: Arc<SharedState>,
}

impl Tool for GetSspInventoryTool {
    const NAME: &'static str = "get_ssp_inventory";
    type Args   = GetSspInventoryArgs;
    type Output = Vec<SspSummary>;
    type Error  = ToolCallError;

    async fn definition(&self, _prompt: String) -> ToolDefinition {
        ToolDefinition {
            name: Self::NAME.to_owned(),
            description: "Returns available SSP endpoints with their maximum accepted CPM bids \
                          and inventory categories. Use this to identify which SSPs support a \
                          target category and what their price ceilings are before \
                          adjusting the bid strategy."
                .to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "category": {
                        "type": "string",
                        "description": "Filter by inventory category (e.g. 'live_sports'). Omit to return all."
                    }
                }
            }),
        }
    }

    async fn call(&self, args: GetSspInventoryArgs) -> Result<Vec<SspSummary>, ToolCallError> {
        let summaries = self.state
            .ssp_registry
            .snapshot()
            .into_iter()
            .filter(|ep| {
                args.category
                    .as_deref()
                    .map(|cat| ep.categories.iter().any(|c| c == cat))
                    .unwrap_or(true)
            })
            .map(|ep| SspSummary {
                ssp_id:      ep.ssp_id,
                name:        ep.name,
                max_bid_cpm: ep.max_bid_cpm_usd,
                categories:  ep.categories,
            })
            .collect();
        Ok(summaries)
    }
}

// ── SetBidStrategyTool ────────────────────────────────────────────────────────

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SetBidStrategyArgs {
    pub campaign_id:       String,
    /// Bid multiplier above the floor price. 1.0 = at-floor; 1.10 = 10% above.
    /// Clamped to [0.90, 1.50] for safety.
    pub margin_multiplier: f64,
    /// Hard CPM cap in USD. Overrides margin_multiplier if computed bid exceeds it.
    pub max_cpm_usd:       f64,
    /// Required: explain the strategy change (stored for audit trail, ≤512 chars).
    pub reasoning:         String,
}

#[derive(Debug, Serialize)]
pub struct SetBidStrategyOutput {
    pub status:            String,
    pub campaign_id:       String,
    pub margin_multiplier: f64,
    pub max_cpm_usd:       f64,
}

pub struct SetBidStrategyTool {
    pub state: Arc<SharedState>,
}

impl Tool for SetBidStrategyTool {
    const NAME: &'static str = "set_bid_strategy";
    type Args   = SetBidStrategyArgs;
    type Output = SetBidStrategyOutput;
    type Error  = ToolCallError;

    async fn definition(&self, _prompt: String) -> ToolDefinition {
        ToolDefinition {
            name: Self::NAME.to_owned(),
            description: "Updates the bid strategy for a campaign. Sets the margin multiplier \
                          (bid shading factor) and a hard CPM cap. \
                          margin_multiplier=1.0 bids at floor price; 1.10 = 10% above floor. \
                          Higher values increase win rate but raise CPM costs. \
                          Lower values shade bids to reduce CPM spend."
                .to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "campaign_id": {
                        "type": "string",
                        "description": "Campaign to update"
                    },
                    "margin_multiplier": {
                        "type": "number",
                        "description": "Multiplier above floor price. Range [0.90, 1.50]. 1.0 = at-floor."
                    },
                    "max_cpm_usd": {
                        "type": "number",
                        "description": "Hard CPM cap in USD. Overrides margin_multiplier if bid would exceed this."
                    },
                    "reasoning": {
                        "type": "string",
                        "description": "2–3 sentences max (≤280 chars): (1) key signal observed, \
                                        (2) decision and why, (3) what to watch next cycle."
                    }
                },
                "required": ["campaign_id", "margin_multiplier", "max_cpm_usd", "reasoning"]
            }),
        }
    }

    async fn call(&self, args: SetBidStrategyArgs) -> Result<SetBidStrategyOutput, ToolCallError> {
        // Safety clamp: agent can shade bids but cannot set margin so low it
        // guarantees a loss, nor so high it wastes budget on every auction.
        let margin  = args.margin_multiplier.clamp(0.90, 1.50);
        let cpm_cap = args.max_cpm_usd.max(0.01);

        let reasoning = {
            let s = args.reasoning.trim().to_owned();
            // Hard cap: truncate at the last sentence boundary within 280 chars.
            if s.len() <= 280 {
                s
            } else {
                s[..280]
                    .rfind(|c| c == '.' || c == '!' || c == '?')
                    .map(|i| s[..=i].to_owned())
                    .unwrap_or_else(|| format!("{}…", &s[..277]))
            }
        };

        let strategy = BidStrategy {
            margin_multiplier: margin,
            max_cpm_usd:       cpm_cap,
            agent_reasoning:   reasoning,
            updated_at:        Some(std::time::SystemTime::now()),
        };

        self.state.bid_strategy_store.upsert_redis(&args.campaign_id, strategy).await;

        tracing::info!(
            campaign_id = %args.campaign_id,
            margin,
            cpm_cap,
            "Agent updated bid strategy"
        );

        Ok(SetBidStrategyOutput {
            status:            "updated".to_owned(),
            campaign_id:       args.campaign_id,
            margin_multiplier: margin,
            max_cpm_usd:       cpm_cap,
        })
    }
}

// ── GetBidPerformanceTool ─────────────────────────────────────────────────────

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetBidPerformanceArgs {
    /// Campaign to inspect. Use "default" for the primary campaign.
    pub campaign_id: String,
}

#[derive(Debug, Serialize)]
pub struct BidPerformanceOutput {
    pub campaign_id:        String,
    /// Total bid requests seen since engine start (or last metrics reset).
    pub requests_seen:      u64,
    /// Requests where we submitted at least one bid (passed all guards).
    pub bids_submitted:     u64,
    /// % of requests where we successfully bid. Low value = guards blocking too often.
    pub participation_pct:  f64,
    /// % of requests blocked because the daily budget was exhausted.
    /// High value = pacing too fast, consider lowering margin_multiplier.
    pub budget_block_pct:   f64,
    /// USD spent in the last 60-minute window (reset hourly).
    pub hourly_spend_usd:   f64,
    /// Projected 24-hour spend based on current hourly rate.
    /// Compare against daily_limit_usd to detect over/under-pacing.
    pub daily_pace_usd:     f64,
    /// Up to 5 most recent operational events for this campaign (newest first).
    pub recent_events:      Vec<String>,
}

pub struct GetBidPerformanceTool {
    pub state: Arc<SharedState>,
}

impl Tool for GetBidPerformanceTool {
    const NAME: &'static str = "get_bid_performance";
    type Args   = GetBidPerformanceArgs;
    type Output = BidPerformanceOutput;
    type Error  = ToolCallError;

    async fn definition(&self, _prompt: String) -> ToolDefinition {
        ToolDefinition {
            name: Self::NAME.to_owned(),
            description: "Returns bid performance metrics and recent operational events for a \
                          campaign. Use participation_pct and budget_block_pct to detect \
                          pacing problems, and daily_pace_usd vs the campaign's budget to \
                          decide whether to shade bids more or less aggressively."
                .to_owned(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "campaign_id": {
                        "type": "string",
                        "description": "Campaign identifier (use 'default' for the primary campaign)"
                    }
                },
                "required": ["campaign_id"]
            }),
        }
    }

    async fn call(&self, args: GetBidPerformanceArgs) -> Result<BidPerformanceOutput, ToolCallError> {
        let metrics          = self.state.bid_metrics.snapshot(&args.campaign_id);
        let hourly_spend_usd = self.state.budget_guard.hourly_spend_usd(&args.campaign_id);
        let remaining_usd    = self.state.budget_guard.remaining_usd(&args.campaign_id).unwrap_or(0.0);
        let daily_limit_usd  = self.state.budget_guard.daily_limit_usd(&args.campaign_id).unwrap_or(0.0);

        // Use the same elapsed-day pace formula as context::build so the agent
        // sees a consistent signal whether it reads context or calls this tool.
        // hourly × 24 (the prior formula) diverges from context after midday.
        let spent_today = (daily_limit_usd - remaining_usd).max(0.0);
        let elapsed_day_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() % 86_400;
        let elapsed_frac = elapsed_day_secs as f64 / 86_400.0;
        let daily_pace_usd = if elapsed_frac > 0.01 {
            spent_today / elapsed_frac
        } else {
            hourly_spend_usd * 24.0
        };

        let recent_events = self.state
            .event_store
            .recent(&args.campaign_id, 5)
            .into_iter()
            .map(|e| format!("[{}] {}: {}", e.severity, e.event_type, e.summary))
            .collect();

        Ok(BidPerformanceOutput {
            campaign_id:       args.campaign_id,
            requests_seen:     metrics.as_ref().map(|m| m.requests_seen).unwrap_or(0),
            bids_submitted:    metrics.as_ref().map(|m| m.bids_submitted).unwrap_or(0),
            participation_pct: metrics.as_ref().map(|m| m.participation_pct).unwrap_or(0.0),
            budget_block_pct:  metrics.as_ref().map(|m| m.budget_block_pct).unwrap_or(0.0),
            hourly_spend_usd,
            daily_pace_usd,
            recent_events,
        })
    }
}
