//! XDP eBPF packet filter — Phase 3 kernel-bypass bid traffic selector.
//!
//! Loaded into the Linux kernel and executed inside the NIC driver's RX path
//! BEFORE the kernel allocates sk_buff / skb objects. This is the earliest
//! possible intervention point in the Linux network stack.
//!
//! Filter logic:
//!   IPv4 + TCP + dst_port == BID_PORT  →  XDP_PASS  (hand to userspace)
//!   everything else                    →  XDP_DROP  (free at NIC level)
//!
//! The "drop everything else" rule is safe only when the fast-path engine
//! runs on a dedicated NIC or VLAN that carries only bid request traffic.
//! For shared NICs, switch to XDP_PASS as the default to avoid dropping
//! management SSH, ICMP, etc.
//!
//! Build:
//!   cargo xtask ebpf-build           # invokes cargo +nightly with BPF target
//!   # Output: target/bpf/ebpf-xdp
//!
//! Business Economics: At 10M RPS on a 10Gbps NIC, each non-bid packet that
//! reaches the kernel stack costs ~200ns of softirq processing. XDP_DROP
//! costs ~20ns (10× cheaper). On a NIC receiving equal mix of bid and
//! non-bid traffic, this saves ~1 CPU core worth of interrupt handling,
//! which translates directly to one extra core available for bid evaluation.

#![no_std]
#![no_main]

use aya_ebpf::{
    bindings::xdp_action,
    macros::xdp,
    programs::XdpContext,
};

/// Destination TCP port the bid engine listens on (must match EngineConfig::listen_addr).
const BID_PORT: u16 = 8080;

// ── Ethernet / IP / TCP header layouts (packed C-compatible structs) ─────────
// The BPF verifier requires every field access to be bounds-checked via
// `ptr_at()`. We cannot use standard libc/kernel headers in no_std eBPF.

#[repr(C, packed)]
struct EthHdr {
    dst_mac:   [u8; 6],
    src_mac:   [u8; 6],
    ethertype: u16, // big-endian: 0x0800 = IPv4
}

#[repr(C, packed)]
struct Ipv4Hdr {
    ihl_version: u8, // low nibble = IHL (header length in 32-bit words)
    tos:         u8,
    tot_len:     u16,
    id:          u16,
    frag_off:    u16,
    ttl:         u8,
    protocol:    u8, // 6 = TCP
    check:       u16,
    src_addr:    u32,
    dst_addr:    u32,
}

#[repr(C, packed)]
struct TcpHdr {
    src_port: u16, // big-endian
    dst_port: u16, // big-endian
    // remaining TCP fields not needed for port filtering
}

const ETH_P_IP:   u16 = 0x0800u16.to_be();
const IP_PROTO_TCP: u8 = 6;
const ETH_HDR_LEN: usize = core::mem::size_of::<EthHdr>();
const IPV4_MIN_HDR: usize = 20;

// ── Bounds-checked pointer helper ─────────────────────────────────────────────
// The BPF verifier requires every memory access to be provably in-bounds.
// This helper performs the bounds check and returns a raw const pointer,
// which the caller dereferences with `unsafe`. All field reads from
// `#[repr(C, packed)]` structs use `core::ptr::read_unaligned` to avoid
// undefined behaviour from unaligned accesses.
#[inline(always)]
fn ptr_at<T>(ctx: &XdpContext, offset: usize) -> Result<*const T, ()> {
    let start = ctx.data();
    let end   = ctx.data_end();
    if start + offset + core::mem::size_of::<T>() > end {
        Err(())
    } else {
        Ok((start + offset) as *const T)
    }
}

#[xdp]
pub fn xdp_bid_filter(ctx: XdpContext) -> u32 {
    // Fail-open: if the filter returns an error (malformed / truncated packet),
    // pass the packet to userspace rather than silently dropping it.
    // The bid engine will reject malformed requests at HTTP parse time.
    match try_filter(&ctx) {
        Ok(action) => action,
        Err(())    => xdp_action::XDP_PASS,
    }
}

fn try_filter(ctx: &XdpContext) -> Result<u32, ()> {
    // ── Step 1: Ethernet header — check EtherType == IPv4 ────────────────────
    let eth: *const EthHdr = ptr_at(ctx, 0)?;
    let ethertype = unsafe { core::ptr::read_unaligned(&(*eth).ethertype) };
    if ethertype != ETH_P_IP {
        // Non-IPv4 frame (ARP, IPv6, VLAN-tagged, etc.) — pass to kernel.
        // These are management packets, not bid requests.
        return Ok(xdp_action::XDP_PASS);
    }

    // ── Step 2: IP header — check Protocol == TCP ────────────────────────────
    let ip: *const Ipv4Hdr = ptr_at(ctx, ETH_HDR_LEN)?;
    let protocol   = unsafe { core::ptr::read_unaligned(&(*ip).protocol) };
    let ihl_nibble = unsafe { core::ptr::read_unaligned(&(*ip).ihl_version) } & 0x0F;
    let ihl_bytes  = ihl_nibble as usize * 4;

    if protocol != IP_PROTO_TCP {
        // UDP, ICMP, etc. — pass to kernel.
        return Ok(xdp_action::XDP_PASS);
    }

    if ihl_bytes < IPV4_MIN_HDR {
        // Malformed IP header IHL.
        return Ok(xdp_action::XDP_PASS);
    }

    // ── Step 3: TCP header — check dst_port == BID_PORT ──────────────────────
    let tcp_offset = ETH_HDR_LEN + ihl_bytes;
    let tcp: *const TcpHdr = ptr_at(ctx, tcp_offset)?;
    let dst_port = u16::from_be(unsafe { core::ptr::read_unaligned(&(*tcp).dst_port) });

    if dst_port == BID_PORT {
        // Bid request traffic — deliver to the engine's TCP accept loop.
        Ok(xdp_action::XDP_PASS)
    } else {
        // Non-bid TCP traffic on this interface — drop at the NIC.
        // Business Economics: each drop at XDP costs ~20ns vs ~200ns for a
        // full kernel-stack traversal. On a dedicated bid NIC, all non-bid
        // traffic is either scanning/DDoS or misconfiguration.
        Ok(xdp_action::XDP_DROP)
    }
}

#[panic_handler]
fn panic(_info: &core::panic::PanicInfo) -> ! {
    // Panics in eBPF programs abort the program; the BPF verifier will
    // statically verify this code path is unreachable in most cases.
    loop {}
}
