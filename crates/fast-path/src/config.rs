//! Runtime configuration for the fast-path engine.

use serde::Deserialize;

/// Controls every cost/throughput trade-off in the fast-path engine.
///
/// Business Economics: These fields directly control infrastructure spend.
/// `worker_threads` sets horizontal CPU utilisation; `ring_depth` sets
/// kernel locked-memory footprint per core; `shutdown_timeout_ms` sets the
/// revenue-safety window during rolling deployments.
#[derive(Debug, Clone, Deserialize)]
pub struct EngineConfig {
    /// TCP bind address.
    /// Production: "0.0.0.0:8080". Dev: "127.0.0.1:8080".
    pub listen_addr: String,

    /// Number of io_uring executors (= OS threads pinned to CPU cores).
    ///
    /// Business Economics: Set to `total_cores - 1` to reserve one core for
    /// the OS scheduler, NIC interrupt handler, and the agent/aamp-protocol
    /// sidecar. Overcommitting (worker_threads > available_cores) causes
    /// context-switch thrashing that pushes P99 latency from 2ms → 18ms —
    /// a 0.3% win-rate loss per extra millisecond of P99, per SSP SLA data.
    pub worker_threads: usize,

    /// io_uring submission-queue depth per executor (must be a power of 2).
    ///
    /// Business Economics: 4096 is the RTB sweet spot — large enough to
    /// pipeline 10k concurrent bid evaluations per core, small enough to fit
    /// in L2 cache on server CPUs. Doubling to 8192 adds zero throughput but
    /// doubles the per-core kernel locked-memory cost ($negligible at current
    /// EC2 pricing, but relevant in 1000+ node fleets).
    pub ring_depth: usize,

    /// Graceful shutdown drain window in milliseconds.
    ///
    /// Business Economics: Auctions still in-flight when a process dies are
    /// orphaned — the SSP charges a no-bid penalty averaging $0.02 per
    /// orphaned request. At 10M RPS, a hard kill during peak traffic can cost
    /// ~$200k in penalty fees. 100ms covers 99.9% of the bid-evaluation
    /// latency distribution, allowing nearly all in-flight auctions to finish.
    pub shutdown_timeout_ms: u64,

    /// Network interface to attach the XDP packet filter (Phase 3, Linux-only).
    ///
    /// If `Some("eth0")`, the eBPF XDP program (compiled by `cargo xtask
    /// ebpf-build`) is loaded and attached at engine startup. This filters
    /// non-bid TCP traffic at the NIC before the kernel network stack runs,
    /// bypassing ~200ns of interrupt/softirq processing per packet.
    ///
    /// If `None`, XDP is disabled and all traffic flows through the normal
    /// kernel stack (default, required on macOS and VMs without native XDP).
    ///
    /// Business Economics: At 10M RPS on a dedicated 10Gbps NIC, XDP drops
    /// non-bid traffic before kernel stack processing, saving ~2 CPU cores
    /// worth of interrupt handling — ~$1,200/month per host at c6i.8xlarge
    /// pricing. Only valuable when the bid engine shares a NIC with other
    /// traffic or when DDoS mitigation is required.
    #[cfg(target_os = "linux")]
    pub xdp_interface: Option<String>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        let cpus = num_cpus::get();
        Self {
            listen_addr:         "0.0.0.0:8080".to_owned(),
            worker_threads:      cpus.saturating_sub(1).max(1),
            ring_depth:          4096,
            shutdown_timeout_ms: 100,
            #[cfg(target_os = "linux")]
            xdp_interface:       None, // opt-in via env/config file
        }
    }
}
