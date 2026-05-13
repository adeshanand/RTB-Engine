//! RAG context builder — compresses SharedState into a compact prompt string.
//!
//! Business Economics: A raw export of campaign logs could reach 50k tokens.
//! Compressing to <500 tokens saves ~$0.15/cycle at claude-sonnet-4-6 pricing
//! (~$3/MTok input). At 24 cycles/day that is $3.60/day saved — ~$1,300/year
//! for a single engine instance. The context still contains every signal the
//! agent needs: budget pacing, SSP price ceilings, and current strategies.

use std::{sync::Arc, time::{SystemTime, UNIX_EPOCH}};
use aamp_protocol::state::SharedState;

/// Build the optimization context string passed to the Claude agent.
///
/// Format:
/// ```text
/// TASK: Optimise bid strategies for the following campaigns.
///
/// BUDGET STATUS:
///   <campaign_id>: $<remaining>/<daily_limit> remaining
///
/// SSP INVENTORY:
///   <name>: max_cpm=$<cpm>, categories=[<cats>]
///
/// CURRENT STRATEGIES:
///   <campaign_id>: margin=<x>x, max_cpm=$<y>
///   Reasoning: <last_agent_reasoning>
/// ```
pub fn build(state: &Arc<SharedState>) -> String {
    let mut lines: Vec<String> = Vec::with_capacity(32);

    lines.push(
        "TASK: Review campaign budget pacing and SSP inventory, then call \
         set_bid_strategy to update margin_multiplier and max_cpm_usd for each \
         campaign. Shade bids (lower margin) when budget is nearly exhausted for \
         the day; raise margin slightly when budget is healthy and win rate is low. \
         Always include your reasoning."
            .to_owned(),
    );

    // ── Budget status + spend velocity ────────────────────────────────────────
    lines.push(String::new());
    lines.push("BUDGET STATUS:".to_owned());

    let strategies = state.bid_strategy_store.snapshot();
    // Seconds elapsed since UTC midnight — used for elapsed-day pace below.
    let elapsed_day_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() % 86_400;

    if strategies.is_empty() {
        lines.push("  (no campaigns)".to_owned());
    } else {
        for (campaign_id, _) in &strategies {
            let remaining    = state.budget_guard.remaining_usd(campaign_id).unwrap_or(0.0);
            let daily_limit  = state.budget_guard.daily_limit_usd(campaign_id).unwrap_or(0.0);
            let hourly_spend = state.budget_guard.hourly_spend_usd(campaign_id);
            let spent_today  = (daily_limit - remaining).max(0.0);

            // Elapsed-day pace: actual spend / fraction of day elapsed.
            // More accurate than hourly × 24 because it uses real accumulated
            // spend and doesn't amplify short bursts.
            //
            // Fallback to hourly × 24 for the first 15 minutes of the day
            // (elapsed_frac near zero would explode the division).
            let elapsed_frac = elapsed_day_secs as f64 / 86_400.0;
            let daily_pace = if elapsed_frac > 0.01 {
                spent_today / elapsed_frac
            } else {
                hourly_spend * 24.0
            };

            lines.push(format!(
                "  {campaign_id}: ${remaining:.2} remaining (limit ${daily_limit:.2}) | \
                 spent ${spent_today:.2} today | \
                 ${hourly_spend:.2} last hour | \
                 ${daily_pace:.0}/day pace"
            ));
        }
    }

    // ── Bid metrics ───────────────────────────────────────────────────────────
    lines.push(String::new());
    lines.push("BID METRICS (since last reset):".to_owned());
    for (campaign_id, _) in &strategies {
        if let Some(m) = state.bid_metrics.snapshot(campaign_id) {
            lines.push(format!(
                "  {campaign_id}: {:.1}% participation | \
                 {:.1}% budget-blocked | \
                 {} requests seen",
                m.participation_pct, m.budget_block_pct, m.requests_seen
            ));
        }
    }

    // ── SSP inventory ─────────────────────────────────────────────────────────
    lines.push(String::new());
    lines.push("SSP INVENTORY:".to_owned());
    let ssps = state.ssp_registry.snapshot();
    if ssps.is_empty() {
        lines.push("  (no SSPs discovered yet)".to_owned());
    } else {
        for ssp in &ssps {
            let cats = ssp.categories.join(", ");
            lines.push(format!(
                "  {}: max_cpm=${:.2}, categories=[{cats}]",
                ssp.name, ssp.max_bid_cpm_usd,
            ));
        }
    }

    // ── Current bid strategies ────────────────────────────────────────────────
    lines.push(String::new());
    lines.push("CURRENT STRATEGIES:".to_owned());
    if strategies.is_empty() {
        lines.push("  (none)".to_owned());
    } else {
        for (campaign_id, strat) in &strategies {
            lines.push(format!(
                "  {campaign_id}: margin={:.2}x, max_cpm=${:.2}",
                strat.margin_multiplier, strat.max_cpm_usd,
            ));
            if !strat.agent_reasoning.is_empty()
                && strat.agent_reasoning != "Default strategy — no agent optimization run yet."
            {
                lines.push(format!("    Last reasoning: {}", strat.agent_reasoning));
            }
        }
    }

    // ── Recent events ─────────────────────────────────────────────────────────
    let has_events = strategies.iter().any(|(id, _)| {
        !state.event_store.recent(id, 1).is_empty()
    });
    if has_events {
        lines.push(String::new());
        lines.push("RECENT EVENTS (newest first):".to_owned());
        for (campaign_id, _) in &strategies {
            let events = state.event_store.recent(campaign_id, 5);
            for ev in &events {
                lines.push(format!(
                    "  [{campaign_id}][{}] {}: {}",
                    ev.severity, ev.event_type, ev.summary
                ));
            }
        }
    }

    lines.push(String::new());
    lines.push(
        "Call get_bid_performance for detailed metrics, check_budget or \
         get_ssp_inventory for more context, then call set_bid_strategy for \
         each campaign that needs adjustment."
            .to_owned(),
    );

    lines.join("\n")
}
