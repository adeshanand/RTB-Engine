/// Unified error type shared across all crates.
///
/// Business Economics: A well-typed error hierarchy lets the Budget Guard
/// distinguish between "bid blocked (RtbError::BudgetExceeded)" and
/// "malformed request (RtbError::Parse)". The distinction matters for
/// metrics: budget blocks are expected and healthy; parse errors signal
/// upstream SSP integration bugs that reduce win rate.
#[derive(thiserror::Error, Debug)]
pub enum RtbError {
    #[error("budget guard blocked bid for campaign `{campaign_id}`: {reason}")]
    BudgetExceeded { campaign_id: String, reason: String },

    #[error("bid request parse failed: {0}")]
    Parse(String),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Redis error: {0}")]
    Redis(String),

    #[error("agent inference failed: {0}")]
    Agent(String),
}
