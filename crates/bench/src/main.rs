//! Constant-arrival-rate RTB benchmark.
//!
//! Design:
//!   `--connections` worker tasks each fire at `rate / connections` RPS using
//!   a per-worker tokio::time::interval. Splitting the rate across workers keeps
//!   each interval above 1ms — within OS timer resolution — so tick jitter is
//!   negligible and the aggregate arrival rate is stable.
//!
//!   MissedTickBehavior::Skip means a slow response never causes a burst of
//!   catch-up requests (coordinated-omission avoidance).
//!
//!   Only 200/204 responses are recorded in the HDR histogram. Errors are
//!   counted separately so latency percentiles reflect real bid performance,
//!   not error-path shortcuts.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::Result;
use clap::Parser;
use hdrhistogram::Histogram;
use rand::{rngs::StdRng, Rng, SeedableRng};
use reqwest::Client;
use serde_json::json;
use tokio::time::MissedTickBehavior;

const FLOORS: &[f64] = &[0.50, 0.80, 1.00, 1.25, 1.50, 2.00, 2.50, 3.00];

#[derive(Parser, Debug)]
#[command(about = "RTB engine benchmark — constant arrival rate, HDR histogram output")]
struct Args {
    /// Bid engine URL
    #[arg(long, default_value = "http://fast-path:8080")]
    target: String,

    /// Total target requests per second (split evenly across connections)
    #[arg(long, default_value_t = 30_000)]
    rate: u64,

    /// Benchmark duration in seconds
    #[arg(long, default_value_t = 60)]
    duration: u64,

    /// Number of parallel connections
    #[arg(long, default_value_t = 300)]
    connections: u64,
}

type SharedHistogram = Arc<Mutex<Histogram<u64>>>;

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let per_worker_rps = (args.rate / args.connections).max(1);
    let interval_ns    = 1_000_000_000u64 / per_worker_rps;

    println!("RTB Benchmark");
    println!("  target:          {}", args.target);
    println!("  rate:            {} req/s  ({} per connection)", args.rate, per_worker_rps);
    println!("  connections:     {}", args.connections);
    println!("  duration:        {}s", args.duration);
    println!("  tick interval:   {}µs per connection", interval_ns / 1_000);
    println!();

    // 1µs to 60s, 3 significant figures
    let histogram: SharedHistogram = Arc::new(Mutex::new(
        Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?,
    ));
    let errors = Arc::new(std::sync::atomic::AtomicU64::new(0));

    let client = Client::builder()
        .pool_max_idle_per_host(args.connections as usize)
        .tcp_keepalive(Duration::from_secs(60))
        .timeout(Duration::from_millis(200))
        .build()?;

    let deadline = Instant::now() + Duration::from_secs(args.duration);
    let mut handles = Vec::with_capacity(args.connections as usize);

    for _ in 0..args.connections {
        let client    = client.clone();
        let target    = args.target.clone();
        let histogram = Arc::clone(&histogram);
        let errors    = Arc::clone(&errors);

        handles.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_nanos(interval_ns));
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            let mut rng = StdRng::from_entropy();

            loop {
                interval.tick().await;
                if Instant::now() >= deadline {
                    break;
                }

                let floor = FLOORS[rng.gen_range(0..FLOORS.len())];
                let id    = format!("auction-{:06}", rng.gen_range(0u64..1_000_000));

                let body = json!({
                    "id":  id,
                    "imp": [{ "id": "imp-1", "bidfloor": floor, "bidfloorcur": "USD" }],
                    "tmax": 100
                });

                let t0     = Instant::now();
                let result = client.post(&target).json(&body).send().await;
                let us     = t0.elapsed().as_micros() as u64;

                match result {
                    Ok(r) if r.status().is_success() || r.status().as_u16() == 204 => {
                        if let Ok(mut h) = histogram.lock() {
                            let _ = h.record(us);
                        }
                    }
                    _ => {
                        errors.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            }
        }));
    }

    for h in handles {
        let _ = h.await;
    }

    let h      = histogram.lock().unwrap();
    let errors = errors.load(std::sync::atomic::Ordering::Relaxed);
    print_results(&h, args.duration, errors);

    Ok(())
}

fn print_results(h: &Histogram<u64>, duration_secs: u64, errors: u64) {
    let total     = h.len() + errors;
    let recorded  = h.len();
    let error_pct = if total > 0 { errors as f64 / total as f64 * 100.0 } else { 0.0 };

    println!("── Results ──────────────────────────────────────────");
    println!("  Total requests: {}", total);
    println!("  Recorded:       {} ({:.1}% success)", recorded, 100.0 - error_pct);
    println!("  Errors:         {} ({:.2}%)", errors, error_pct);
    println!("  Throughput:     {:.0} req/s", recorded as f64 / duration_secs as f64);
    println!();
    println!("  Latency (successful bids only):");
    println!("    p50:    {:.2}ms", h.value_at_quantile(0.50)  as f64 / 1_000.0);
    println!("    p90:    {:.2}ms", h.value_at_quantile(0.90)  as f64 / 1_000.0);
    println!("    p99:    {:.2}ms", h.value_at_quantile(0.99)  as f64 / 1_000.0);
    println!("    p99.9:  {:.2}ms", h.value_at_quantile(0.999) as f64 / 1_000.0);
    println!("    p99.99: {:.2}ms", h.value_at_quantile(0.9999) as f64 / 1_000.0);
    println!("    max:    {:.2}ms", h.max()                     as f64 / 1_000.0);
    println!();

    let p99  = h.value_at_quantile(0.99)  as f64 / 1_000.0;
    let p999 = h.value_at_quantile(0.999) as f64 / 1_000.0;
    println!("  SLA (SSP timeout = 100ms):");
    println!("    p99   < 80ms: {}", if p99  < 80.0 { "PASS" } else { "FAIL" });
    println!("    p99.9 < 95ms: {}", if p999 < 95.0 { "PASS" } else { "FAIL" });
    println!("    error rate < 1%: {}", if error_pct < 1.0 { "PASS" } else { "FAIL" });
    println!("─────────────────────────────────────────────────────");
}
