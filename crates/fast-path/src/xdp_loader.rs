//! XDP eBPF program loader — Linux / Phase 3 only.
//!
//! Loads a pre-compiled eBPF ELF object file (produced by `cargo xtask
//! ebpf-build`) and attaches it to a network interface as an XDP program.
//! Returns an RAII `XdpGuard` that detaches and unloads the program when
//! dropped, ensuring clean shutdown during rolling deployments.
//!
//! Build the XDP program first:
//!   cargo xtask ebpf-build           # compiles crates/ebpf-xdp to BPF ELF
//!   # Output: target/bpf/ebpf-xdp
//!
//! Then enable at runtime:
//!   xdp_interface = "eth0"           # in EngineConfig / environment
//!
//! Business Economics: The XDP program runs inside the NIC driver's interrupt
//! handler, before sk_buff allocation (~200ns of kernel stack processing).
//! On a 10Gbps NIC handling mixed traffic, dropping non-bid packets at XDP
//! saves 2-4 CPU cores of softirq processing, freeing them for bid evaluation.
//! This translates directly to more concurrent auctions and higher revenue
//! throughput without adding hardware.

use std::path::Path;

use aya::{
    programs::{Xdp, XdpFlags},
    Ebpf,
};
use tracing::info;

/// RAII handle to a loaded XDP program.
///
/// The `Ebpf` object owns the kernel-side BPF program. Dropping this guard
/// detaches the program from the interface and unloads it from the kernel.
pub struct XdpGuard {
    // Naming the field `_ebpf` (not `ebpf`) keeps it alive while suppressing
    // the "field is never read" warning — the drop side-effect is the purpose.
    _ebpf: Ebpf,
}

/// Load the XDP eBPF program from `elf_path` and attach it to `interface`.
///
/// Fails gracefully: the caller should log the error and continue without XDP
/// rather than aborting the bid server. The bid pipeline works correctly
/// without XDP — it only loses the kernel-bypass performance gain.
///
/// # Arguments
/// * `interface` — NIC name (e.g. "eth0", "ens5"). Must support XDP in at
///   least SKB mode (all Linux NICs do); DRV mode requires a driver with
///   native XDP support (e.g. mlx5, i40e, ixgbe).
/// * `elf_path`  — path to the compiled eBPF ELF, relative to the working
///   directory. Typically `target/bpf/ebpf-xdp` after `cargo xtask ebpf-build`.
pub fn attach(interface: &str, elf_path: &Path) -> anyhow::Result<XdpGuard> {
    // Load the eBPF object file produced by `cargo xtask ebpf-build`.
    let mut ebpf = Ebpf::load_file(elf_path)?;

    // Retrieve the program by name (must match the #[xdp] fn name in the eBPF crate).
    let program: &mut Xdp = ebpf
        .program_mut("xdp_bid_filter")
        .ok_or_else(|| anyhow::anyhow!(
            "xdp_bid_filter not found in {:?}; rebuild with `cargo xtask ebpf-build`",
            elf_path
        ))?
        .try_into()?;

    program.load()?;

    // XdpFlags::default() = SKB mode (software fallback, works on all NICs).
    // For DRV mode (true kernel bypass), use XdpFlags::DRV_MODE — requires
    // a NIC with native XDP driver support.
    program.attach(interface, XdpFlags::default())
        .map_err(|e| anyhow::anyhow!(
            "XDP attach to {}: {}. Check interface name and kernel version (≥5.8 required).",
            interface, e
        ))?;

    info!(
        interface,
        path = %elf_path.display(),
        "Phase 3: XDP bid filter attached (SKB mode)"
    );

    Ok(XdpGuard { _ebpf: ebpf })
}
