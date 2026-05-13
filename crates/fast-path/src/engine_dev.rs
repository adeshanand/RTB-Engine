//! Tokio dev-fallback engine (macOS / non-Linux).
//!
//! Implements the same Phase 3 bid pipeline as engine.rs using Tokio I/O.
//! NOT for benchmarking — Glommio/io_uring is required for production numbers.
//!
//! Phase 3 changes:
//!   - FlatBuffers binary response replaces serde_json::to_writer
//!   - PooledBuf output buffer replaces Vec::with_capacity per request
//!   - AtomicI64 budget guard is used automatically (same state as Linux)
//!   XDP is Linux-only; this engine always runs without kernel bypass.

use std::sync::Arc;

use aamp_protocol::SharedState;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    signal,
    sync::watch,
};
use tracing::{error, info, warn};

use crate::{bid_eval, buffer_pool::PooledBuf, config::EngineConfig, fbs_bid, http_parser};

const HTTP_400: &[u8] = b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
const HTTP_204: &[u8] = b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n";

pub fn run(cfg: EngineConfig, state: Arc<SharedState>) -> anyhow::Result<()> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cfg.worker_threads)
        .enable_all()
        .build()?;

    rt.block_on(async move {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        tokio::spawn(async move {
            if signal::ctrl_c().await.is_ok() {
                info!("[DEV] Ctrl-C; shutting down");
                let _ = shutdown_tx.send(true);
            }
        });

        let (bid_result, api_result) = tokio::join!(
            run_bid_server(&cfg, Arc::clone(&state), shutdown_rx.clone()),
            aamp_protocol::run_api(state, 8081),
        );
        if let Err(e) = api_result { error!(error = %e, "AAMP API exited"); }
        let _ = bid_result;
    });

    Ok(())
}

async fn run_bid_server(
    cfg:      &EngineConfig,
    state:    Arc<SharedState>,
    shutdown: watch::Receiver<bool>,
) {
    let listener = match TcpListener::bind(&cfg.listen_addr).await {
        Ok(l) => l,
        Err(e) => { error!(error = %e, "Failed to bind bid listener"); return; }
    };

    info!(
        addr    = %cfg.listen_addr,
        workers = cfg.worker_threads,
        "[DEV] Bid server listening via Tokio (Phase 3: FlatBuffers + PooledBuf)"
    );

    let timeout = cfg.shutdown_timeout_ms;

    loop {
        if *shutdown.borrow() {
            info!("[DEV] Shutdown; draining");
            tokio::time::sleep(std::time::Duration::from_millis(timeout)).await;
            break;
        }

        tokio::select! {
            res = listener.accept() => {
                match res {
                    Ok((stream, _)) => {
                        let state    = Arc::clone(&state);
                        let shutdown = shutdown.clone();
                        tokio::spawn(handle_connection(stream, state, shutdown));
                    }
                    Err(e) => warn!(error = %e, "[DEV] Accept error"),
                }
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
        }
    }
}

async fn handle_connection(
    mut stream: TcpStream,
    state:      Arc<SharedState>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut read_buf   = vec![0u8; 65536];
    let mut total_read = 0usize;

    loop {
        if *shutdown.borrow() { break; }

        let n = tokio::select! {
            result = stream.read(&mut read_buf[total_read..]) => {
                match result {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(_) => break,
                }
            }
            _ = shutdown.changed() => break,
        };
        total_read += n;

        let parsed = match http_parser::parse_request(&read_buf[..total_read]) {
            Err(_)      => { let _ = stream.write_all(HTTP_400).await; break; }
            Ok(None)    => continue,
            Ok(Some(p)) => p,
        };

        let body_end = parsed.body_offset + parsed.content_length;
        if total_read < body_end { continue; }

        let body = &mut read_buf[parsed.body_offset..body_end];

        let bid_req: shared_types::BidRequest = match simd_json::from_slice(body) {
            Ok(req) => req,
            Err(_) => {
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
