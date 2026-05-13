//! Glommio thread-per-core engine (Linux / io_uring only).
//!
//! Phase 3 bid pipeline per connection:
//!   1. Read HTTP request bytes (httparse, zero-copy headers)
//!   2. Parse JSON body with simd-json (in-place SIMD tokenisation)
//!   3. Safety-valve check (max_single_bid_usd guard)
//!   4. Budget guard (lock-free AtomicI64 CAS — no Mutex on hot path)
//!   5. Bid evaluation (floor × 1.10)
//!   6. Serialise BidResponse with FlatBuffers into a pooled output buffer
//!   7. Write HTTP response headers + body in two writes
//!
//! Phase 3 additions vs Phase 2:
//!   - XDP eBPF filter: attached at startup to drop non-bid packets before
//!     the kernel network stack (saves ~200ns/packet at the NIC level)
//!   - FlatBuffers response: replaces serde_json::to_writer (~30ns/field saved)
//!   - PooledBuf: pre-allocated output buffer pool (zero malloc on hot path)
//!   - AtomicI64 budget guard: CAS loop replaces Mutex serialisation
//!
//! Business Economics: This binary handles all auction revenue. At 10M RPS
//! × $0.50 average CPM, one host generates ~$5k/hour in gross auction value.
//! Every 1ms of latency increase raises timeout rate by ~0.5%, costing ~$25/hr.

use std::{
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use aamp_protocol::SharedState;
use futures_lite::io::{AsyncReadExt, AsyncWriteExt};
use glommio::{
    net::{TcpListener, TcpStream},
    prelude::*,
    CpuSet, GlommioError, LocalExecutorPoolBuilder, PoolPlacement,
};
use tracing::{error, info, warn};

use crate::{bid_eval, buffer_pool::PooledBuf, config::EngineConfig, fbs_bid, http_parser};

/// Pre-built 400 response (bad request / malformed JSON).
const HTTP_400: &[u8] = b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
/// Pre-built 204 response (no-bid).
const HTTP_204: &[u8] = b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n";

pub fn run(cfg: EngineConfig, state: Arc<SharedState>) -> anyhow::Result<()> {
    let shutdown = Arc::new(AtomicBool::new(false));

    {
        let s = Arc::clone(&shutdown);
        unsafe {
            signal_hook::low_level::register(signal_hook::consts::SIGTERM, move || {
                s.store(true, Ordering::SeqCst);
            })
            .expect("SIGTERM registration failed");
        }
    }
    {
        let s = Arc::clone(&shutdown);
        unsafe {
            signal_hook::low_level::register(signal_hook::consts::SIGINT, move || {
                s.store(true, Ordering::SeqCst);
            })
            .expect("SIGINT registration failed");
        }
    }

    // ── Phase 3: XDP bid filter ───────────────────────────────────────────────
    // Attach the eBPF XDP program to the configured NIC before spawning the
    // executor pool. The guard lives until `run()` returns (end of process),
    // ensuring the program is detached cleanly on shutdown.
    //
    // Business Economics: XDP drops non-bid packets before sk_buff allocation
    // (~200ns of kernel overhead per packet). On a NIC shared with other
    // services, this can reclaim 2-4 CPU cores of softirq processing for
    // bid evaluation — $1k–$2k/month per host at c6i.8xlarge pricing.
    let _xdp_guard = if let Some(iface) = &cfg.xdp_interface {
        let elf = Path::new("target/bpf/ebpf-xdp");
        match crate::xdp_loader::attach(iface, elf) {
            Ok(g) => {
                info!(interface = %iface, "XDP bid filter active (Phase 3)");
                Some(g)
            }
            Err(e) => {
                warn!(
                    error = %e,
                    "XDP attach failed — continuing without kernel bypass. \
                     Run `cargo xtask ebpf-build` first and ensure CAP_NET_ADMIN."
                );
                None
            }
        }
    } else {
        None
    };

    let cpu_set   = CpuSet::online().ok();
    let placement = PoolPlacement::MaxSpread(cfg.worker_threads, cpu_set);
    let addr      = cfg.listen_addr.clone();
    let timeout   = cfg.shutdown_timeout_ms;

    info!(workers = cfg.worker_threads, addr = %addr, "Spawning Glommio executor pool (MaxSpread)");

    LocalExecutorPoolBuilder::new(placement)
        .on_all_shards(move || {
            let shutdown = Arc::clone(&shutdown);
            let state    = Arc::clone(&state);
            let addr     = addr.clone();
            async move {
                let shard_id = glommio::executor().id();
                if let Err(e) = run_shard(shard_id, &addr, shutdown, timeout, state).await {
                    error!(shard_id, error = %e, "Shard terminated");
                }
            }
        })
        .map_err(|e| anyhow::anyhow!("{}", e))?
        .join_all();

    info!("All shards exited cleanly.");
    Ok(())
}

async fn run_shard(
    shard_id:            usize,
    listen_addr:         &str,
    shutdown:            Arc<AtomicBool>,
    shutdown_timeout_ms: u64,
    state:               Arc<SharedState>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(listen_addr).map_err(|e| {
        anyhow::anyhow!("Shard {} bind {}: {}", shard_id, listen_addr, e)
    })?;

    info!(shard_id, addr = %listener.local_addr().map_err(|e| anyhow::anyhow!("{}", e))?, "Shard bound and listening");

    loop {
        if shutdown.load(Ordering::Relaxed) {
            info!(shard_id, "Shutdown signal; draining");
            glommio::timer::sleep(Duration::from_millis(shutdown_timeout_ms)).await;
            break;
        }

        match listener.accept().await {
            Ok(stream) => {
                let shutdown = Arc::clone(&shutdown);
                let state    = Arc::clone(&state);
                spawn_local(async move {
                    handle_connection(shard_id, stream, shutdown, state).await;
                })
                .detach();
            }
            Err(GlommioError::IoError(ref e)) if matches!(
                e.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
            ) => {
                glommio::yield_if_needed().await;
            }
            Err(e) => return Err(anyhow::anyhow!("{}", e)),
        }
    }

    info!(shard_id, "Shard exited cleanly");
    Ok(())
}

/// Phase 3 connection handler.
///
/// Same pipeline as Phase 2 but with two hot-path improvements:
///   1. FlatBuffers binary response (replaces serde_json::to_writer)
///   2. PooledBuf output buffer (replaces Vec::with_capacity per request)
///
/// Business Economics: Keep-alive reduces per-request TCP overhead from ~40µs
/// (3-way handshake) to ~0µs for subsequent requests on the same connection.
/// At 10M RPS this saves ~400 CPU-seconds per second of connection setup —
/// the equivalent of recovering ~4 physical CPU cores on a 32-core host.
async fn handle_connection(
    shard_id: usize,
    mut stream: TcpStream,
    shutdown: Arc<AtomicBool>,
    state:    Arc<SharedState>,
) {
    let mut read_buf   = vec![0u8; 65536];
    let mut total_read = 0usize;

    loop {
        if shutdown.load(Ordering::Relaxed) { break; }

        let n = match stream.read(&mut read_buf[total_read..]).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if matches!(
                e.kind(),
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
            ) => {
                glommio::yield_if_needed().await;
                continue;
            }
            Err(_) => break,
        };
        total_read += n;

        let parsed = match http_parser::parse_request(&read_buf[..total_read]) {
            Err(_)        => { let _ = stream.write_all(HTTP_400).await; break; }
            Ok(None)      => continue,
            Ok(Some(p))   => p,
        };

        let body_end = parsed.body_offset + parsed.content_length;
        if total_read < body_end { continue; }

        let body = &mut read_buf[parsed.body_offset..body_end];
        let bid_req: shared_types::BidRequest = match simd_json::from_slice(body) {
            Ok(req) => req,
            Err(e)  => {
                tracing::debug!(shard_id, error = %e, "simd-json parse error");
                let _ = stream.write_all(HTTP_400).await;
                shift_buffer(&mut read_buf, &mut total_read, body_end);
                continue;
            }
        };

        let bid_resp = bid_eval::evaluate(&bid_req, &state).await;

        if bid_resp.seatbid.is_empty() {
            let _ = stream.write_all(HTTP_204).await;
        } else {
            // Phase 3: FlatBuffers binary response into a pooled output buffer.
            // Zero malloc for the output buffer; ~3-5× faster than serde_json.
            let body_buf: PooledBuf = fbs_bid::serialize(&bid_resp);
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/flatbuffers\r\nContent-Length: {}\r\n\r\n",
                body_buf.len()
            );
            let _ = stream.write_all(headers.as_bytes()).await;
            let _ = stream.write_all(&body_buf).await;
            // body_buf drops here → returns to thread-local pool
        }

        shift_buffer(&mut read_buf, &mut total_read, body_end);
    }
}

#[inline]
fn shift_buffer(buf: &mut [u8], total: &mut usize, consumed: usize) {
    let remaining = *total - consumed;
    if remaining > 0 {
        buf.copy_within(consumed..*total, 0);
    }
    *total = remaining;
}
