# Agentic RTB Engine — Backlog

Tasks are ordered by dependency. A task cannot be started until every task it depends on is complete.

---

## Master Summary

| # | Task | Why It's Pending | Dependencies |
|---|------|-----------------|--------------|
| 1 | Win notice prerequisites — `Bid.nurl`, `EngineConfig.public_hostname`, FlatBuffers update, bid construction | SSP has nowhere to call back after an auction win; `Bid` struct has no `nurl` field and serializer has no slot for it | None — first in chain |
| 2 | Win/loss notice endpoint + Prometheus win counters | Can't receive win notices until Task 1 puts a valid URL in each bid | Task 1 |
| 3 | Enrich agent context and `GetBidPerformanceTool` with win rate + clearing price | Metrics don't exist in `BidMetrics` until Task 2 adds them | Task 2 |
| 4 | Remove hardcoded PREAMBLE rules → genuine autonomous reasoning | Removing rules without the win-rate signal would make the agent worse, not better | Task 3 |
| 5 | Event-driven agent triggers — wire `POST /agent/optimize` + threshold-based auto-fire | Lower-value without win rate (Task 2); the trigger mechanism itself has no hard dependency | Task 2 (soft) |
| 6 | Cross-cycle trend memory — 24-hour rolling hourly snapshot | Requires win rate + clearing price counters to be worth recording | Task 2 |
| 7 | SSP deal negotiation — agent-initiated webhook execution | Requires a real SSP counterparty with a negotiation API; all other agentic signals should be stable first | Tasks 1–4 + external SSP integration |
| D1 | Replace `KEYS strategy:*` with cursor-based `SCAN` in `load_from_redis()` | O(N) Redis scan blocks server for entire key space; safe at low scale, degrades under high key count | None |
| D2 | Fix FlatBuffers schema type: `nbr: int` → `nbr: uint` in `bid.fbs` | Type mismatch with Rust `Option<u32>`; safe at current OpenRTB code values but breaks `flatc`-generated consumers | None |
| D3 | Return HTTP 413 for requests with `Content-Length > 65536` in engine | Currently issues a silent TCP close; SSPs receive a broken connection with no diagnostic response | None |
| D4 | Guard `BidMetrics::snapshot()` against phantom Prometheus label creation | `with_label_values()` creates zero-value time series for any queried campaign ID, polluting the metrics registry | None |

---

## Task 1 — Win Notice Prerequisites

| Task | Why It's Pending | Dependencies |
|------|-----------------|--------------|
| Add `nurl`/`lurl` to `Bid` struct; add `public_hostname` to `EngineConfig`; update `bid_eval.rs` to construct win/loss URLs per bid; update `fbs_bid.rs` to serialize `nurl` into FlatBuffers output | `Bid` currently has only `id`, `impid`, `price`. No `nurl` means SSPs have no URL to fire when we win an auction — win/loss data is permanently unavailable until this is fixed | None |

### Prompt for New Session

```
You are working on a production Rust RTB (Real-Time Bidding) engine called
RTB-Engine. It targets ~10M RPS with sub-millisecond latency.
The workspace is a Cargo workspace at the project root.

## Your task

Implement win-notice prerequisites across four files. This is purely structural
— no new logic, no new routes. Just add the fields and wire them through.

## Background

OpenRTB 2.x win notices work like this:
- The buyer (us) includes a `nurl` (win notification URL) in each `Bid` object.
- When we win an auction, the SSP fires GET {nurl}, substituting the macro
  `${AUCTION_PRICE}` with the actual clearing price before firing.
- Optionally, `lurl` (loss notification URL) is fired when we lose, also with
  `${AUCTION_PRICE}` (what the WINNER paid — gold signal for bid shading).
- Example nurl: `http://engine-1.prod:8081/win/bid-abc/default?price=${AUCTION_PRICE}`
- Example lurl: `http://engine-1.prod:8081/loss/bid-abc/default?price=${AUCTION_PRICE}`

## File 1 — `crates/shared-types/src/bid.rs`

Current `Bid` struct:
```rust
pub struct Bid {
    pub id:    String,
    pub impid: String,
    pub price: f64,
}
```

Add two optional fields:
```rust
pub struct Bid {
    pub id:    String,
    pub impid: String,
    pub price: f64,
    /// Win notification URL. SSP fires GET {nurl} with ${AUCTION_PRICE}
    /// substituted when this bid wins. Optional — omit when engine has no
    /// public_hostname configured.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nurl:  Option<String>,
    /// Loss notification URL. SSP fires GET {lurl} with ${AUCTION_PRICE}
    /// substituted when another buyer wins. Gives us the clearing price
    /// even on lost auctions — the primary signal for bid shading.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lurl:  Option<String>,
}
```

## File 2 — `crates/fast-path/src/config.rs`

Current `EngineConfig`:
```rust
pub struct EngineConfig {
    pub listen_addr:         String,
    pub worker_threads:      usize,
    pub ring_depth:          usize,
    pub shutdown_timeout_ms: u64,
    #[cfg(target_os = "linux")]
    pub xdp_interface:       Option<String>,
}
```

Add one field:
```rust
/// Public hostname for win/loss notice callbacks (e.g. "engine-1.prod.example.com:8081").
/// When Some, `bid_eval` constructs nurl and lurl for every bid.
/// When None, win/loss notices are disabled (single-process dev mode).
/// Set via AAMP_PUBLIC_HOSTNAME environment variable or config file.
pub win_notice_host: Option<String>,
```

In `Default`, read from `AAMP_PUBLIC_HOSTNAME` env var:
```rust
win_notice_host: std::env::var("AAMP_PUBLIC_HOSTNAME").ok(),
```

## File 3 — `crates/fast-path/src/bid_eval.rs`

Current `Bid` construction inside `evaluate`:
```rust
seat_bids.push(SeatBid {
    seat: DEFAULT_CAMPAIGN.to_owned(),
    bid: vec![Bid {
        id:    generate_bid_id(),
        impid: imp.id.clone(),
        price: candidate_price,
    }],
});
```

Change the function signature to accept `win_notice_host: Option<&str>` (pass
`state.win_notice_host.as_deref()` — you will also need to add
`win_notice_host: Option<String>` to `SharedState` OR pass the config
separately). The simplest approach: add `win_notice_host: Option<String>` to
`SharedState` (set from `EngineConfig` in `main.rs`).

Construct nurl/lurl per bid:
```rust
let bid_id = generate_bid_id();
let (nurl, lurl) = if let Some(host) = &state.win_notice_host {
    (
        Some(format!(
            "http://{host}/win/{bid_id}/{campaign_id}?price=${{AUCTION_PRICE}}"
        )),
        Some(format!(
            "http://{host}/loss/{bid_id}/{campaign_id}?price=${{AUCTION_PRICE}}"
        )),
    )
} else {
    (None, None)
};
seat_bids.push(SeatBid {
    seat: campaign_id.to_owned(),
    bid: vec![Bid { id: bid_id, impid: imp.id.clone(), price: candidate_price, nurl, lurl }],
});
```

Note: `${AUCTION_PRICE}` must be written as a literal string in the URL —
the SSP substitutes this macro before firing. In Rust string literals, write
`"${{AUCTION_PRICE}}"` to produce the literal `${AUCTION_PRICE}`.

## File 4 — `crates/fast-path/src/fbs_bid.rs`

The FlatBuffers serialiser has hardcoded vtable slot offsets at the top:
```rust
mod bid_vt { pub const ID: u16 = 4; pub const IMPID: u16 = 6; pub const PRICE: u16 = 8; }
```

Add two new slots for `nurl` (index 3) and `lurl` (index 4):
```rust
mod bid_vt {
    pub const ID:    u16 = 4;
    pub const IMPID: u16 = 6;
    pub const PRICE: u16 = 8;
    pub const NURL:  u16 = 10;
    pub const LURL:  u16 = 12;
}
```

Update `build_bid` to write them (strings must be created BEFORE `start_table`):
```rust
fn build_bid(fbb: &mut FlatBufferBuilder, bid: &shared_types::Bid)
    -> WIPOffset<flatbuffers::TableFinishedWIPOffset>
{
    let id_off    = fbb.create_string(&bid.id);
    let impid_off = fbb.create_string(&bid.impid);
    let nurl_off  = bid.nurl.as_deref().map(|s| fbb.create_string(s));
    let lurl_off  = bid.lurl.as_deref().map(|s| fbb.create_string(s));

    let start = fbb.start_table();
    fbb.push_slot_always(bid_vt::ID,    id_off);
    fbb.push_slot_always(bid_vt::IMPID, impid_off);
    fbb.push_slot::<f64>(bid_vt::PRICE, bid.price, 0.0);
    if let Some(n) = nurl_off { fbb.push_slot_always(bid_vt::NURL, n); }
    if let Some(l) = lurl_off { fbb.push_slot_always(bid_vt::LURL, l); }
    fbb.end_table(start)
}
```

## SharedState change

In `crates/aamp-protocol/src/state.rs`, add to `SharedState`:
```rust
pub win_notice_host: Option<String>,
```
Set to `None` in `new_in_memory()` and `new_with_redis()`.

In `crates/fast-path/src/main.rs`, after building `state`, set the field:
```rust
// Not possible on Arc<SharedState> directly — either use a separate field
// passed to evaluate(), or add win_notice_host to EngineConfig and pass cfg
// alongside state where needed.
```
Simplest: pass `cfg.win_notice_host.as_deref()` as a third argument to
`bid_eval::evaluate`. Update the signature accordingly.

## Acceptance criteria
- `cargo check --workspace` passes on macOS
- A `Bid` with `nurl = Some(...)` serialises correctly in the serde JSON round-trip test
- FlatBuffers `build_bid` writes nurl/lurl slots without panicking
- When `AAMP_PUBLIC_HOSTNAME` is not set, `nurl` and `lurl` are `None` and
  omitted from the serialised bid (no change to SSP-visible behaviour)
```

---

## Task 2 — Win/Loss Notice Endpoint + Prometheus Win Counters

| Task | Why It's Pending | Dependencies |
|------|-----------------|--------------|
| Add `GET /win/{bid_id}/{campaign_id}` and `GET /loss/{bid_id}/{campaign_id}` routes to the AAMP API; parse clearing price from query param; add `rtb_wins_total`, `rtb_losses_total`, and `rtb_clearing_price_usd` Prometheus metrics to `BidMetrics`; record an `IngestedEvent` per notice for agent visibility | SSPs cannot call back until Task 1 puts a valid URL in each bid | Task 1 |

### Prompt for New Session

```
You are working on a production Rust RTB engine called RTB-Engine.
It targets ~10M RPS. The workspace is a Cargo workspace.

## Background

The engine now includes `nurl` and `lurl` in each bid (Task 1). When we win
an auction, the SSP fires GET /win/{bid_id}/{campaign_id}?price={clearing_price}.
When we lose, GET /loss/{bid_id}/{campaign_id}?price={clearing_price}.
The `price` query param is the actual clearing price in CPM USD.

The `BidMetrics` struct in `crates/aamp-protocol/src/state.rs` is backed by
a Prometheus `Registry`. It currently has four `CounterVec` metrics:
- `rtb_requests_total`
- `rtb_bids_submitted_total`
- `rtb_blocked_safety_total`
- `rtb_blocked_budget_total`

All labeled by `campaign_id`.

## Your task

### 1. Add win/loss counters to `BidMetrics` in `state.rs`

Add to `BidMetrics`:
```rust
wins_total:           prometheus::CounterVec,   // rtb_wins_total
losses_total:         prometheus::CounterVec,   // rtb_losses_total
clearing_price_sum:   prometheus::CounterVec,   // rtb_clearing_price_usd_total (sum)
clearing_price_count: prometheus::CounterVec,   // rtb_clearing_price_count_total (for avg)
```

Register in `BidMetrics::new()`. Add a method:
```rust
pub fn record_win(&self, campaign_id: &str, clearing_price_usd: f64) {
    let lbl = &[campaign_id];
    self.wins_total.with_label_values(lbl).inc();
    self.clearing_price_sum.with_label_values(lbl).inc_by(clearing_price_usd);
    self.clearing_price_count.with_label_values(lbl).inc();
}

pub fn record_loss(&self, campaign_id: &str, clearing_price_usd: f64) {
    let lbl = &[campaign_id];
    self.losses_total.with_label_values(lbl).inc();
    // Record competitor's clearing price — same counters, same label
    self.clearing_price_sum.with_label_values(lbl).inc_by(clearing_price_usd);
    self.clearing_price_count.with_label_values(lbl).inc();
}
```

Also add to `BidMetricsSnapshot`:
```rust
pub wins:               u64,
pub losses:             u64,
pub win_rate_pct:       f64,   // wins / (wins + losses) * 100
pub avg_clearing_price: f64,   // clearing_price_sum / clearing_price_count
```

Update `BidMetrics::snapshot()` to populate these fields.

### 2. Add routes to `crates/aamp-protocol/src/api.rs`

The Axum router currently has these routes. Add two more:
```rust
.route("/win/{bid_id}/{campaign_id}",  get(win_notice))
.route("/loss/{bid_id}/{campaign_id}", get(loss_notice))
```

Handler structs:
```rust
#[derive(serde::Deserialize)]
struct NoticeQuery {
    price: Option<f64>,   // clearing price in CPM USD; SSP may omit it
}

async fn win_notice(
    State(state): State<AppState>,
    Path((bid_id, campaign_id)): Path<(String, String)>,
    Query(q): Query<NoticeQuery>,
) -> impl IntoResponse {
    let clearing_price = q.price.unwrap_or(0.0);
    state.bid_metrics.record_win(&campaign_id, clearing_price);
    state.event_store.push(IngestedEvent {
        event_type:  "win_notice".to_owned(),
        campaign_id: campaign_id.clone(),
        summary:     format!("Won auction bid={bid_id} clearing_price=${clearing_price:.4}"),
        severity:    "info".to_owned(),
        occurred_at: unix_now(),
    });
    StatusCode::OK
}

async fn loss_notice(
    State(state): State<AppState>,
    Path((bid_id, campaign_id)): Path<(String, String)>,
    Query(q): Query<NoticeQuery>,
) -> impl IntoResponse {
    let clearing_price = q.price.unwrap_or(0.0);
    state.bid_metrics.record_loss(&campaign_id, clearing_price);
    state.event_store.push(IngestedEvent {
        event_type:  "loss_notice".to_owned(),
        campaign_id: campaign_id.clone(),
        summary:     format!("Lost auction bid={bid_id} winner_paid=${clearing_price:.4}"),
        severity:    "info".to_owned(),
        occurred_at: unix_now(),
    });
    StatusCode::OK
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
```

Add `axum::extract::Query` to the imports.

### 3. Add `GET /metrics` comment update

The route already exists (added in previous work). No change needed.

## Acceptance criteria
- `cargo check --workspace` passes
- GET /win/bid-123/default?price=1.25 returns 200 and increments
  `rtb_wins_total{campaign_id="default"}` by 1
- GET /loss/bid-456/default?price=2.10 returns 200 and increments
  `rtb_losses_total{campaign_id="default"}` by 1
- `BidMetrics::snapshot("default").win_rate_pct` returns correct ratio
- Win/loss events appear in `EventStore` and are visible via
  `GetBidPerformanceTool` in the next agent cycle
```

---

## Task 3 — Enrich Agent Context + GetBidPerformanceTool with Win Rate

| Task | Why It's Pending | Dependencies |
|------|-----------------|--------------|
| Update `context::build` and `GetBidPerformanceTool` to expose win rate, loss rate, avg clearing price, and bid/clearing ratio to the Claude agent | These metrics don't exist until Task 2 adds the win/loss counters | Task 2 |

### Prompt for New Session

```
You are working on a production Rust RTB engine called RTB-Engine.
The agent crate uses rig-core 0.35 with Anthropic Claude claude-sonnet-4-6.

## Background

`BidMetrics` in `crates/aamp-protocol/src/state.rs` now has win/loss counters
(Task 2). `BidMetricsSnapshot` has these fields:
- `requests_seen`, `bids_submitted`, `blocked_safety`, `blocked_budget`
- `participation_pct`, `budget_block_pct`
- `wins`, `losses`, `win_rate_pct`, `avg_clearing_price`

The agent's optimization cycle calls two things:
1. `context::build(&state)` — builds a compact (<500 token) prompt string
2. `GetBidPerformanceTool::call()` — returns `BidPerformanceOutput` to Claude
   when Claude calls the `get_bid_performance` tool

## Your task

### 1. Update `BidPerformanceOutput` in `crates/agent/src/tools.rs`

Add to the struct:
```rust
pub wins:               u64,
pub losses:             u64,
pub win_rate_pct:       f64,
/// Average CPM clearing price across wins + losses. The ratio
/// `bid_price / avg_clearing_price` is the primary bid-shading signal:
/// >1.0 means we're overbidding (shade down), <1.0 means underbidding.
pub avg_clearing_price_usd: f64,
```

Update `GetBidPerformanceTool::call()` to populate these from
`state.bid_metrics.snapshot(&args.campaign_id)`.

### 2. Update `context::build` in `crates/agent/src/context.rs`

In the BID METRICS section, currently:
```
  {campaign_id}: {participation_pct}% participation | {budget_block_pct}% budget-blocked | {n} requests seen
```

Extend to:
```
  {campaign_id}: {participation_pct:.1}% participation | {budget_block_pct:.1}% budget-blocked
    win_rate={win_rate_pct:.1}% | avg_clearing=${avg_clearing:.4} | {requests_seen} requests
```

If `avg_clearing_price > 0` and the current strategy's `margin_multiplier` is
known, also add:
```
    bid/clearing ratio: {bid_price_estimate / avg_clearing:.2}x
```
where `bid_price_estimate` = `floor_estimate * margin_multiplier`. Use 1.0 as
the floor estimate since exact floor is per-auction — what matters is the trend.

### 3. Update PREAMBLE hint in `crates/agent/src/lib.rs`

In the PREAMBLE, the `get_bid_performance` tool description says:
"Call this FIRST each cycle to observe the effect of prior changes."

Update the surrounding guidance to mention the new fields:
"Use win_rate_pct and avg_clearing_price_usd to evaluate bid shading
effectiveness. A win_rate below 30% with healthy budget suggests bids are
below market. avg_clearing_price is the market price signal for shading."

## Acceptance criteria
- `cargo check --workspace` passes
- `GetBidPerformanceTool` output JSON includes `win_rate_pct` and
  `avg_clearing_price_usd`
- Context string includes win rate and clearing price when metrics exist
- Existing tests still pass
```

---

## Task 4 — Remove Hardcoded PREAMBLE Rules → Genuine Autonomous Reasoning

| Task | Why It's Pending | Dependencies |
|------|-----------------|--------------|
| Strip the explicit if-then rules from the agent PREAMBLE and replace with a description of available signals, letting Claude reason from market data rather than executing pre-written conditionals | Without win rate and clearing price (Task 3), the agent has insufficient signal to reason autonomously — removing the rules would make decisions worse | Task 3 |

### Prompt for New Session

```
You are working on a production Rust RTB engine called RTB-Engine.
The agent uses rig-core 0.35 + Anthropic Claude claude-sonnet-4-6.

## The problem

The current PREAMBLE in `crates/agent/src/lib.rs` contains hardcoded rules:

  "2. If budget_block_pct > 20%: shade bids (lower margin_multiplier)
   3. If participation_pct < 60% and budget is healthy: raise margin_multiplier
   4. If daily_pace_usd > daily budget: aggressive shade needed immediately.
   5. If daily_pace_usd < 50% of daily budget and it's past noon: consider raising."

These are if-then rules. Claude executes them mechanically and paraphrases
them as "reasoning". This is not autonomous intelligence — it's a rule
interpreter with extra latency.

Now that the agent receives win_rate_pct, avg_clearing_price_usd, and a
bid/clearing ratio (Task 3), it has the actual market signal needed to reason
from first principles.

## Your task

Replace the PREAMBLE constant in `crates/agent/src/lib.rs` with:

```rust
const PREAMBLE: &str = "\
You are the bid optimization agent for an RTB engine running at ~10M requests \
per second. Your goal is to maximize campaign ROI in first-price auctions.

You have four tools:
- get_bid_performance: win rate, avg clearing price, budget-block rate, \
  hourly spend, daily pace, recent events. Call this FIRST each cycle.
- check_budget: remaining daily balance for a campaign.
- get_ssp_inventory: available SSPs and their CPM ceilings.
- set_bid_strategy: update margin_multiplier [0.90–1.50] and max_cpm_usd.

Key signals and what they mean:
- win_rate_pct: percentage of auctions won. Low win rate with healthy budget \
  means bids are below market clearing price.
- avg_clearing_price_usd: the market price. Compare this against the current \
  bid price (floor × margin_multiplier) to understand overbid or underbid.
- budget_block_pct: percentage of requests rejected because daily budget was \
  exhausted. High value means the campaign is spending too fast.
- participation_pct: percentage of requests where we submitted a bid at all. \
  Low value with healthy budget means the safety valve is too tight.
- daily_pace_usd vs remaining budget: pacing signal.

Hard constraints you must respect:
- Never set margin_multiplier below 0.90 (guaranteed loss on every win).
- Never set margin_multiplier above 1.50 (50% premium wastes CPM budget).
- Always call set_bid_strategy at the end of each cycle, even small adjustments.
- Always provide a detailed reasoning field explaining your logic and the \
  specific data points that drove the decision.";
```

The key changes:
1. Rules 2–5 are REMOVED entirely.
2. Claude is given signal definitions, not conclusions.
3. Hard safety constraints remain (0.90/1.50 clamp, required reasoning).

## Why this matters

With the old PREAMBLE, Claude's "reasoning" is: "budget_block_pct is 25%
which is >20%, so per rule 2 I am lowering margin_multiplier."
With the new PREAMBLE, Claude's reasoning must be: "win_rate is 4%, budget
is healthy, avg_clearing_price is $2.10 but our current bid at margin 1.10×
floor implies ~$1.65 — we are systematically underbidding the market by $0.45.
I will raise margin_multiplier to close the gap while monitoring budget pace."

That is the difference between rule execution and autonomous intelligence.

## Acceptance criteria
- `cargo check --workspace` passes
- PREAMBLE contains no explicit threshold comparisons (no `> 20%`, no `< 60%`)
- PREAMBLE still contains the hard constraint block (0.90/1.50, required reasoning)
- The agent still calls set_bid_strategy every cycle (enforced by PREAMBLE text)
```

---

## Task 5 — Event-Driven Agent Triggers

| Task | Why It's Pending | Dependencies |
|------|-----------------|--------------|
| Wire `POST /agent/optimize` to actually fire an optimization cycle; add threshold-based auto-triggers (budget below 10%, budget exhausted); implement using a `tokio::sync::mpsc` channel from the API thread to the agent task | Currently returns `"queued"` with no action; win/loss data (Task 2) makes the trigger output meaningful | Task 2 (soft — can be implemented without it, but the triggered cycle is higher-value with win rate data) |

### Prompt for New Session

```
You are working on a production Rust RTB engine called RTB-Engine.
The workspace is a Cargo workspace. The engine uses a two-runtime architecture
on Linux: Glommio on the main thread for bid fast-path, and a dedicated Tokio
thread for the AAMP API + agent background tasks.

## The problem

`POST /agent/optimize` in `crates/aamp-protocol/src/api.rs` currently returns:
```json
{"status": "queued", "message": "Optimization cycle will run within the next 5-minute interval..."}
```
It does nothing. The agent ONLY runs every 300 seconds on a timer.

## Your task

### 1. Add an `AgentTrigger` channel to `SharedState`

In `crates/aamp-protocol/src/state.rs`, add:
```rust
pub agent_trigger: tokio::sync::mpsc::Sender<AgentTriggerReason>,
agent_trigger_rx:  std::sync::Mutex<Option<tokio::sync::mpsc::Receiver<AgentTriggerReason>>>,
```

```rust
#[derive(Debug)]
pub enum AgentTriggerReason {
    ManualApi,
    BudgetCritical { campaign_id: String, remaining_pct: f64 },
    BudgetExhausted { campaign_id: String },
}
```

In `SharedState::new_in_memory()` and `new_with_redis()`:
```rust
let (tx, rx) = tokio::sync::mpsc::channel(16);
Self {
    ...
    agent_trigger:    tx,
    agent_trigger_rx: std::sync::Mutex::new(Some(rx)),
}
```

Add a method to take the receiver (called once at startup):
```rust
pub fn take_agent_trigger_rx(
    &self,
) -> Option<tokio::sync::mpsc::Receiver<AgentTriggerReason>> {
    self.agent_trigger_rx.lock().ok()?.take()
}
```

### 2. Wire `trigger_agent_optimize` in `api.rs`

```rust
async fn trigger_agent_optimize(State(state): State<AppState>) -> impl IntoResponse {
    let _ = state.agent_trigger.try_send(AgentTriggerReason::ManualApi);
    (StatusCode::ACCEPTED, Json(serde_json::json!({ "status": "triggered" })))
}
```

Import `AgentTriggerReason` from `crate::state`.

### 3. Update `BudgetGuard::try_spend` to emit a trigger when budget drops low

After a successful CAS decrement in `try_spend`, check the remaining balance:
```rust
let remaining_pct = (current - amount_microdollars) as f64
    / entry.daily_limit_microdollars as f64 * 100.0;
if remaining_pct < 10.0 {
    // Non-blocking: if channel is full, skip — next bid will retry
    // Need access to the trigger sender from BudgetGuard
}
```

The cleanest approach: add `trigger: Option<tokio::sync::mpsc::Sender<AgentTriggerReason>>`
to `BudgetGuard`. Set it from `SharedState` after construction.

### 4. Update the agent loop in `main.rs` to consume trigger events

In the background task that runs the agent every 300 seconds, replace the
`interval.tick().await` loop with a `tokio::select!` that fires on EITHER
the interval OR a trigger message:

```rust
let mut rx = state.take_agent_trigger_rx().expect("agent trigger rx already taken");
let agent = RtbAgent::new(Arc::clone(&state));
let mut interval = tokio::time::interval(std::time::Duration::from_secs(300));
loop {
    tokio::select! {
        _ = interval.tick() => {
            tracing::debug!("Agent cycle: scheduled timer");
        }
        reason = rx.recv() => {
            match reason {
                Some(r) => tracing::info!(reason = ?r, "Agent cycle: event-driven trigger"),
                None    => break, // sender dropped
            }
        }
    }
    if let Err(e) = agent.run_optimization_cycle().await {
        tracing::warn!(error = %e, "Agent optimization cycle failed");
    }
}
```

This must be done in BOTH the Linux (`rt.block_on`) and macOS (`agent_rt.spawn`) branches.

## Acceptance criteria
- `cargo check --workspace` passes
- POST /agent/optimize returns `{"status": "triggered"}` and fires a real cycle
- When budget drops below 10%, an agent cycle fires within the current tick
- Timer-based 300s cycle continues to work when no trigger fires
```

---

## Task 6 — Cross-Cycle Trend Memory

| Task | Why It's Pending | Dependencies |
|------|-----------------|--------------|
| Add a 24-hour rolling window of hourly snapshots (win rate, spend, clearing price per campaign) so the agent can reason about trends rather than point-in-time state | Win/loss counters must exist before there's anything worth snapshotting; recording point-in-time snapshots without win rate produces low-value trend data | Task 2 |

### Prompt for New Session

```
You are working on a production Rust RTB engine called RTB-Engine.

## Background

The agent currently sees only the CURRENT state: budget remaining, last hour's
spend, current bid metrics. It cannot answer questions like:
- "Has win rate been declining over the past 6 hours?"
- "Was yesterday's CPM higher than today's at this time?"
- "Is the budget burn rate accelerating?"

## Your task

Add a `TrendStore` to `SharedState` that captures hourly snapshots of key
metrics per campaign, retaining the last 24 hours.

### 1. New struct in `crates/aamp-protocol/src/state.rs`

```rust
#[derive(Clone, Debug, Serialize)]
pub struct HourlySnapshot {
    pub hour_unix:          u64,    // UTC hour timestamp (unix_ts / 3600 * 3600)
    pub spend_usd:          f64,    // total spend in this hour
    pub requests_seen:      u64,
    pub bids_submitted:     u64,
    pub wins:               u64,
    pub losses:             u64,
    pub win_rate_pct:       f64,
    pub avg_clearing_price: f64,
    pub margin_multiplier:  f64,    // what the agent set during this hour
}

pub struct TrendStore {
    inner: RwLock<HashMap<String, VecDeque<HourlySnapshot>>>,
    max_hours: usize,   // 24
}

impl TrendStore {
    pub fn new() -> Self {
        Self { inner: RwLock::new(HashMap::new()), max_hours: 24 }
    }

    pub fn push_snapshot(&self, campaign_id: &str, snap: HourlySnapshot) {
        if let Ok(mut map) = self.inner.write() {
            let deque = map.entry(campaign_id.to_owned()).or_default();
            deque.push_back(snap);
            if deque.len() > self.max_hours {
                deque.pop_front();
            }
        }
    }

    pub fn recent(&self, campaign_id: &str, n: usize) -> Vec<HourlySnapshot> {
        self.inner
            .read()
            .ok()
            .and_then(|map| {
                map.get(campaign_id)
                    .map(|d| d.iter().rev().take(n).cloned().collect())
            })
            .unwrap_or_default()
    }
}
```

Add `pub trend_store: TrendStore` to `SharedState`. Initialize in both constructors.

### 2. Snapshot capture in `main.rs`

In the hourly velocity reset task (already exists, runs every 3600s), add a
snapshot capture BEFORE the reset so we record the hour's final values:

```rust
// After interval.tick().await, BEFORE resetting velocity:
for id in velocity_state.budget_guard.campaign_ids() {
    let snap = build_snapshot(&id, &velocity_state);
    velocity_state.trend_store.push_snapshot(&id, snap);
    velocity_state.budget_guard.reset_hourly_velocity(&id);
}
```

Implement `build_snapshot`:
```rust
fn build_snapshot(campaign_id: &str, state: &SharedState) -> HourlySnapshot {
    let metrics = state.bid_metrics.snapshot(campaign_id)
        .unwrap_or_default(); // BidMetricsSnapshot needs Default impl
    let strategy = state.bid_strategy_store.snapshot()
        .into_iter().find(|(id, _)| id == campaign_id)
        .map(|(_, s)| s.margin_multiplier).unwrap_or(1.10);
    HourlySnapshot {
        hour_unix:          current_hour_unix(),
        spend_usd:          state.budget_guard.hourly_spend_usd(campaign_id),
        requests_seen:      metrics.requests_seen,
        bids_submitted:     metrics.bids_submitted,
        wins:               metrics.wins,
        losses:             metrics.losses,
        win_rate_pct:       metrics.win_rate_pct,
        avg_clearing_price: metrics.avg_clearing_price,
        margin_multiplier:  strategy,
    }
}

fn current_hour_unix() -> u64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs();
    now / 3600 * 3600
}
```

### 3. Add trend section to `context::build` in `crates/agent/src/context.rs`

```rust
lines.push(String::new());
lines.push("TREND (last 6 hours, newest first):".to_owned());
for (campaign_id, _) in &strategies {
    let snaps = state.trend_store.recent(campaign_id, 6);
    if snaps.is_empty() { continue; }
    lines.push(format!("  {campaign_id}:"));
    for s in &snaps {
        lines.push(format!(
            "    h-{}: win={:.0}% clr=${:.3} spend=${:.2} margin={:.2}x",
            // Hours ago
            (current_hour_unix() - s.hour_unix) / 3600,
            s.win_rate_pct, s.avg_clearing_price, s.spend_usd, s.margin_multiplier
        ));
    }
}
```

This adds ~100 tokens per campaign per cycle — within the <500 token budget
for 1–2 campaigns.

## Acceptance criteria
- `cargo check --workspace` passes
- After 1+ hours of running, `trend_store.recent("default", 6)` returns
  snapshots with correct win rate and spend values
- Context string includes a TREND section when snapshots exist
```

---

## Task 7 — Agent-Initiated SSP Deal Negotiation

| Task | Why It's Pending | Dependencies |
|------|-----------------|--------------|
| Implement `POST /negotiate/deal` to actually execute webhook-based SSP negotiation; add a `NegotiateDealTool` to the RtbAgent so Claude can autonomously initiate private marketplace deals | Requires a real SSP counterparty with a negotiation webhook API; all other agent signals should be stable before adding autonomous deal-making; SSP integration is external | Tasks 1–4 complete; external SSP with deal negotiation webhook |

### Prompt for New Session

```
You are working on a production Rust RTB engine called RTB-Engine.

## Background

The current `POST /negotiate/deal` route in `crates/aamp-protocol/src/api.rs`
returns a stub response:
```json
{ "deal_id": "deal-xxxxxxxx", "status": "pending_phase4_agent_execution", "agreed_cpm": null }
```

Private marketplace (PMP) deals are pre-negotiated fixed-price contracts
between a buyer (us) and an SSP. A deal gives us:
- Guaranteed access to specific inventory (e.g. live sports, premium news)
- A fixed CPM, often 3–5× open auction prices but with guaranteed fill
- Priority over open auction bidders

The agent should be able to autonomously identify when a PMP deal would
improve ROI versus open auction bidding and initiate negotiation.

## Your task

### 1. Implement the deal negotiation HTTP call

SSP deal negotiation is SSP-specific. The common pattern:
1. POST to `{ssp_discovery_url}/deals` with deal parameters
2. SSP responds synchronously with an accepted CPM or counter-offer
3. We store the deal in a `DealStore` (new struct, similar to `BidStrategyStore`)

Add `DealStore` to `SharedState`:
```rust
#[derive(Clone, Debug, Serialize)]
pub struct Deal {
    pub deal_id:      String,
    pub ssp_id:       String,
    pub categories:   Vec<String>,
    pub agreed_cpm:   f64,
    pub min_daily_imps: u64,
    pub created_at:   u64,
    pub expires_at:   Option<u64>,
}

pub struct DealStore {
    inner: RwLock<HashMap<String, Deal>>,   // keyed by deal_id
}
```

In `negotiate_deal` handler, use `reqwest` (already in aamp-protocol deps)
to POST to the SSP's negotiation endpoint. The SSP URL comes from
`SspRegistry` — look up `req.ssp_id`, use its `discovery_url` as the base.

```rust
async fn negotiate_deal(
    State(state): State<AppState>,
    Json(req): Json<NegotiateDealRequest>,
) -> impl IntoResponse {
    let ssp = {
        let eps = state.ssp_registry.endpoints.read()
            .unwrap_or_else(|p| p.into_inner());
        eps.get(&req.ssp_id).cloned()
    };
    let Some(ssp) = ssp else {
        return (StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": "unknown ssp_id"}))).into_response();
    };

    let negotiation_url = format!("{}/deals", ssp.discovery_url);
    let client = reqwest::Client::new();
    let body = serde_json::json!({
        "categories":     req.target_categories,
        "max_cpm_usd":    req.max_deal_cpm_usd,
        "min_daily_imps": req.min_daily_imps,
    });

    match client.post(&negotiation_url).json(&body)
        .timeout(std::time::Duration::from_secs(5))
        .send().await
    {
        Ok(resp) if resp.status().is_success() => {
            // Parse SSP response — agreed CPM may differ from our max
            let agreed: serde_json::Value = resp.json().await.unwrap_or_default();
            let agreed_cpm = agreed["cpm"].as_f64().unwrap_or(req.max_deal_cpm_usd);
            let deal_id = format!("deal-{}", uuid_v4_string());
            let deal = Deal {
                deal_id:        deal_id.clone(),
                ssp_id:         req.ssp_id.clone(),
                categories:     req.target_categories,
                agreed_cpm,
                min_daily_imps: req.min_daily_imps,
                created_at:     unix_now(),
                expires_at:     None,
            };
            state.deal_store.insert(deal);
            Json(NegotiateDealResponse {
                deal_id, status: "active".to_owned(),
                ssp_id: req.ssp_id, agreed_cpm: Some(agreed_cpm),
            }).into_response()
        }
        _ => (StatusCode::BAD_GATEWAY,
              Json(serde_json::json!({"error": "SSP negotiation failed"}))).into_response(),
    }
}
```

### 2. Add `NegotiateDealTool` to the agent

In `crates/agent/src/tools.rs`, add a tool that lets Claude initiate a deal:
```rust
pub struct NegotiateDealArgs {
    pub ssp_id:           String,
    pub target_categories: Vec<String>,
    pub max_cpm_usd:      f64,
    pub min_daily_imps:   u64,
    pub reasoning:        String,
}
```

The tool POSTs to the local AAMP API (`http://localhost:8081/negotiate/deal`).
The agent calls this tool when win rate data shows open-auction CPM for a
category is consistently near SSP ceiling prices (suggesting a PMP deal would
be cheaper and more reliable).

Register the tool in `RtbAgent::run_optimization_cycle()` in `lib.rs`.

### 3. Update the PREAMBLE to describe when to negotiate deals

Add a paragraph explaining that `negotiate_deal` should be called when:
- A specific SSP's inventory is consistently available at near-ceiling CPM
- Win rate for a category is <20% despite healthy budget
- avg_clearing_price / max_bid_cpm for an SSP > 0.9 (we're near-ceiling)

## Acceptance criteria
- `cargo check --workspace` passes
- POST /negotiate/deal with a known ssp_id attempts an HTTP call to
  `{ssp.discovery_url}/deals` and returns the SSP's response
- `NegotiateDealTool` appears in the agent's tool list
- Failed SSP calls return 502 with an error message
- Note: end-to-end testing requires a real or mock SSP webhook endpoint
```

---

## Technical Debt / QA Audit Findings

These issues were identified during the final QA audit. None are show-stoppers — the engine is safe and correct at current scale. Each is documented here so it is not forgotten. No item is a dependency for Tasks 1–7.

---

### D1 — Replace `KEYS strategy:*` with cursor-based `SCAN` in `load_from_redis()`

**File**: `crates/aamp-protocol/src/state.rs` (around the `load_from_redis` function)

**Issue**: `KEYS strategy:*` is an O(N) command that scans the entire Redis key space in a single blocking operation. On a shared Redis cluster with millions of keys, this can block all other Redis clients for hundreds of milliseconds while the scan completes. The call happens on startup and on every strategy pub/sub notification.

**Risk**: Low at current scale (few campaigns, dedicated Redis). High in a production fleet with a shared Redis instance and thousands of keys.

**Fix**:
```rust
// Replace KEYS with cursor-based SCAN
let mut cursor = 0u64;
let mut all_keys: Vec<String> = Vec::new();
loop {
    let (next_cursor, keys): (u64, Vec<String>) = redis::cmd("SCAN")
        .arg(cursor)
        .arg("MATCH").arg("strategy:*")
        .arg("COUNT").arg(100)
        .query_async(conn).await?;
    all_keys.extend(keys);
    cursor = next_cursor;
    if cursor == 0 { break; }
}
```

**Acceptance criteria**: `load_from_redis()` uses no `KEYS` commands. Integration test with 10,000+ Redis keys confirms the scan completes without blocking.

---

### D2 — Fix FlatBuffers Schema Type: `nbr: int` → `nbr: uint`

**File**: `crates/shared-types/schemas/bid.fbs` (the `BidResponse` table's `nbr` field)

**Issue**: The FlatBuffers schema declares `nbr: int` (signed 32-bit). The Rust struct uses `Option<u32>` (unsigned 32-bit). The handwritten serializer casts `u32 as i32` at the call site in `fbs_bid.rs`. This is safe for all current OpenRTB `nbr` codes (0–99), but:

1. Any `flatc`-generated consumer in another language (Go, Python, JS) will see a signed int and may reject values > 2,147,483,647 differently.
2. If a future OpenRTB code uses a value above 2,147,483,647 (unlikely but spec-possible), the cast silently produces a negative number.

**Risk**: Low — no `flatc`-generated consumers exist today. The cast is safe for all known OpenRTB `nbr` values.

**Fix**: Change `nbr: int` to `nbr: uint` in `bid.fbs` and remove the `as i32` cast in `fbs_bid.rs`. Regenerate any downstream schema consumers.

**Acceptance criteria**: `flatc --rust bid.fbs` generates code with `u32` for `nbr`. No `as i32` cast in `fbs_bid.rs`. Existing FlatBuffers round-trip test passes.

---

### D3 — Return HTTP 413 for Oversized Requests

**Files**: `crates/fast-path/src/engine.rs` and `crates/fast-path/src/engine_dev.rs`

**Issue**: The HTTP parser checks `Content-Length` and silently closes the TCP connection if the body exceeds 65,536 bytes. The SSP receives a broken TCP connection with no HTTP status code, no diagnostic information, and no indication of whether the engine is alive.

**Risk**: Medium operationally. A misconfigured SSP sending large payloads will see connection resets and may classify the engine as unavailable, triggering SSP-side circuit breakers or suppressing bid requests.

**Fix**: Before closing the connection, write a well-formed HTTP 413 response:
```rust
if body_len > 65536 {
    let _ = stream.write_all(
        b"HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    ).await;
    return Ok(());
}
```

**Acceptance criteria**: A request with `Content-Length: 70000` receives HTTP 413 with a `Connection: close` header. The engine logs a `warn`-level event. The SSP-facing connection is not abruptly reset.

---

### D4 — Guard `BidMetrics::snapshot()` Against Phantom Prometheus Label Creation

**File**: `crates/aamp-protocol/src/state.rs` (`BidMetrics::snapshot` method)

**Issue**: `BidMetrics::snapshot(campaign_id)` calls `with_label_values(&[campaign_id])` on each `CounterVec` to read metric values. The Prometheus library's `with_label_values()` creates a new zero-value time series if the label doesn't exist yet. If Claude hallucinates a campaign ID when calling `GetBidPerformanceTool` (e.g. `"campaign-99"` instead of `"default"`), the call creates phantom zero-value metrics in the registry that will be scraped by Prometheus indefinitely.

**Risk**: Low — phantom series are harmless data noise and have negligible memory cost at current campaign counts. Risk grows if many unique phantom IDs are created over time (unbounded registry growth).

**Fix**: Check whether the campaign exists before calling `with_label_values()`:
```rust
pub fn snapshot(&self, campaign_id: &str) -> Option<BidMetricsSnapshot> {
    // Only return metrics if the campaign has at least one recorded request
    // (i.e. label was created by record(), not by a read call)
    if !self.known_campaigns.contains(campaign_id) {
        return None;
    }
    // ... existing with_label_values() calls ...
}
```
Where `known_campaigns` is a `DashSet<String>` populated by `record()`.

**Acceptance criteria**: Calling `snapshot("phantom-campaign")` returns `None` and does not create new Prometheus time series. `snapshot("default")` continues to return correct values after at least one `record()` call.

