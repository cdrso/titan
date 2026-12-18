//! TTN2 packet sizes in bytes, measured inside the UDP payload.
//!
//! Both peers must agree on these layouts. The codec and bandwidth accounting
//! should share these sizes so a layout change is reflected in both places.

/// Maximum TTN2 packet size, including its header and excluding UDP and IP headers.
pub const MAX_DATAGRAM_BYTES: usize = 1_200;

/// Maximum application payload of one message in a DATA packet.
pub const MAX_PAYLOAD_BYTES: usize = 1_024;

/// Every TTN2 packet starts with 16 bytes of framing and route information
/// followed by two 16-byte session nonces.
pub const HEADER_BYTES: usize = 48;

/// A HEARTBEAT carries the sender's sent and last confirmed positions.
pub const HEARTBEAT_BYTES: usize = HEADER_BYTES + 2 * size_of::<u64>();

/// A STATUS carries the receiver's released, ready and credit limit positions.
pub const STATUS_BYTES: usize = HEADER_BYTES + 3 * size_of::<u64>();
