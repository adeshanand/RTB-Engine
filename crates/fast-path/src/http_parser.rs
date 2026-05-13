//! Lightweight HTTP/1.x request parser for the fast-path.
//!
//! Uses `httparse` for zero-copy header parsing (header values are borrowed
//! directly from the input buffer). Only the content-length value is extracted
//! as an owned integer — no heap allocation per request.
//!
//! Business Economics: At 10M RPS, even a 1µs overhead per request adds up
//! to 10 CPU-seconds per second. httparse is purpose-built for this workload:
//! it parses headers in ~150ns on a modern CPU, versus ~1µs for a generic
//! HTTP library. That 850ns saving across 10M RPS equals ~8.5 CPU cores
//! recovered — equivalent to $5k/month in EC2 savings on a 64-core fleet.

use httparse::{Request, Status, EMPTY_HEADER};

/// Result of a successful HTTP request header parse.
pub struct ParsedRequest {
    /// Byte offset where the request body begins in the input buffer.
    pub body_offset:    usize,
    /// Value of the `Content-Length` header (0 if absent).
    pub content_length: usize,
    /// HTTP method ("GET", "POST", etc.).
    #[allow(dead_code)] // Phase 3: used for routing non-bid HTTP endpoints
    pub method:         &'static str,
}

/// Attempts to parse HTTP/1.x request headers from `buf`.
///
/// Returns:
/// - `Ok(Some(parsed))` — headers complete, body starts at `parsed.body_offset`.
/// - `Ok(None)` — headers incomplete, caller should read more bytes.
/// - `Err(reason)` — malformed HTTP request, caller should send 400.
///
/// The function does NOT read the body; the caller is responsible for ensuring
/// `buf[body_offset..body_offset+content_length]` is fully received before
/// passing the body slice to the simd-json parser.
pub fn parse_request(buf: &[u8]) -> Result<Option<ParsedRequest>, &'static str> {
    // Stack-allocate 32 header slots.
    // OpenRTB bid requests typically send 5–10 headers; 32 is a safe ceiling.
    let mut headers = [EMPTY_HEADER; 32];
    let mut req     = Request::new(&mut headers);

    match req.parse(buf) {
        Ok(Status::Complete(header_len)) => {
            let method = match req.method {
                Some("POST") => "POST",
                Some("GET")  => "GET",
                Some(m) => {
                    tracing::debug!(method = %m, "Unexpected HTTP method");
                    "OTHER"
                }
                None => return Err("missing method"),
            };

            // Extract Content-Length header (required for bid requests).
            let content_length = req
                .headers
                .iter()
                .find(|h| h.name.eq_ignore_ascii_case("content-length"))
                .and_then(|h| std::str::from_utf8(h.value).ok())
                .and_then(|v| v.trim().parse::<usize>().ok())
                .unwrap_or(0);

            Ok(Some(ParsedRequest {
                body_offset: header_len,
                content_length,
                method,
            }))
        }
        Ok(Status::Partial) => Ok(None),
        Err(_) => Err("malformed HTTP request"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_post_with_content_length() {
        let raw = b"POST /bid HTTP/1.1\r\nHost: engine\r\nContent-Length: 12\r\n\r\nhello world!";
        let result = parse_request(raw).unwrap().unwrap();
        assert_eq!(result.method, "POST");
        assert_eq!(result.content_length, 12);
        assert_eq!(&raw[result.body_offset..], b"hello world!");
    }

    #[test]
    fn returns_none_on_partial_headers() {
        let raw = b"POST /bid HTTP/1.1\r\nHost: engi";
        assert!(parse_request(raw).unwrap().is_none());
    }
}
