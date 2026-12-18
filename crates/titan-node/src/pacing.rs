//! Reference pacing policy for a node on an Ethernet/IPv4 network.
//!
//! These values are fixed for the initial benchmarks. If tuning becomes
//! configurable, deployment checks and the runtime scheduler should use the
//! same per-node settings. The TTN2 packet layout stays in `titan-protocol`.

use titan_protocol::{HEARTBEAT_BYTES, STATUS_BYTES};

/// Reserve outbound bandwidth for feedback and recovery requests even when
/// data traffic saturates the node. The 5% split is experimental. A busy
/// receiver may need more control bandwidth while its data budget sits idle.
pub(crate) const CONTROL_PERCENT: u64 = 5;

/// New messages and retransmissions share the remaining outbound bandwidth.
pub(crate) const DATA_PERCENT: u64 = 100 - CONTROL_PERCENT;

/// An idle sender sends HEARTBEAT and an idle receiver sends STATUS at this
/// interval to signal liveness. Active feedback and loss probes can occur sooner.
const IDLE_INTERVAL_MS: u64 = 10;

/// Budget a whole number of packets per second for each idle route end.
const IDLE_PACKETS_PER_SECOND: u64 = 1_000_u64.div_ceil(IDLE_INTERVAL_MS);

/// Bytes of link time per packet beyond the TTN2 payload on untagged Ethernet.
/// UDP adds 8 bytes, IPv4 adds 20, and Ethernet adds 14 for the header, 4 for
/// the checksum, 8 for the preamble and start delimiter, and 12 for the gap.
/// Other network paths should supply their own overhead.
const PACKET_OVERHEAD_BYTES: u64 = 8 + 20 + 14 + 4 + 8 + 12;

/// Wire cost of one idle sender's HEARTBEAT, in bytes.
const HEARTBEAT_WIRE_BYTES: u64 = HEARTBEAT_BYTES as u64 + PACKET_OVERHEAD_BYTES;

/// Wire cost of one idle receiver's STATUS, in bytes.
const STATUS_WIRE_BYTES: u64 = STATUS_BYTES as u64 + PACKET_OVERHEAD_BYTES;

/// Outbound bits per second for one idle sending route.
pub(crate) const IDLE_HEARTBEAT_BPS: u64 = HEARTBEAT_WIRE_BYTES * 8 * IDLE_PACKETS_PER_SECOND;

/// Outbound bits per second for one idle receiving route, shared by all its readers.
pub(crate) const IDLE_STATUS_BPS: u64 = STATUS_WIRE_BYTES * 8 * IDLE_PACKETS_PER_SECOND;
