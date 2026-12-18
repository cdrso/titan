//! Deterministic benchmark inputs shared by Titan and the reference transports.
//! Times are relative to the start of a run. Generating events never reads a clock.

use std::num::{NonZeroU16, NonZeroU32};
use titan_node::RouteId;
use titan_protocol::MAX_PAYLOAD_BYTES;

const NANOS_PER_SECOND: u64 = 1_000_000_000;

/// Zero-based position in the run across all routes. A retry keeps the same ID.
/// Each transport assigns its own sequence numbers independently.
pub type EventId = u64;

/// Message size in bytes, including the application ID in the first eight bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PayloadLen(NonZeroU16);

impl TryFrom<usize> for PayloadLen {
    type Error = WorkloadError;

    fn try_from(bytes: usize) -> Result<Self, Self::Error> {
        let valid = size_of::<EventId>()..=MAX_PAYLOAD_BYTES;
        u16::try_from(bytes)
            .ok()
            .filter(|_| valid.contains(&bytes))
            .and_then(NonZeroU16::new)
            .map(Self)
            .ok_or(WorkloadError::InvalidPayloadLen(bytes))
    }
}

impl PayloadLen {
    /// Number of bytes to offer or claim for this message.
    pub fn get(self) -> usize {
        usize::from(self.0.get())
    }
}

/// Target rate across all routes, from 1 to 1,000,000,000 events per second.
/// The upper bound keeps consecutive single-event offers at least 1 ns apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventRate(NonZeroU32);

impl TryFrom<u32> for EventRate {
    type Error = WorkloadError;

    fn try_from(rate: u32) -> Result<Self, Self::Error> {
        NonZeroU32::new(rate)
            .filter(|rate| u64::from(rate.get()) <= NANOS_PER_SECOND)
            .map(Self)
            .ok_or(WorkloadError::InvalidRate(rate))
    }
}

/// A route and payload size in a repeating pattern or recorded trace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessageSpec {
    pub route_id: RouteId,
    pub payload_len: PayloadLen,
}

/// One recorded offer. [`replay`] uses its position in the trace as its event ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TraceEntry {
    /// Nanoseconds from the start of the run.
    pub scheduled_ns: u64,
    pub message: MessageSpec,
}

/// One planned application offer. Keep its scheduled time even if a send blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduledEvent {
    pub id: EventId,
    pub scheduled_ns: u64,
    pub message: MessageSpec,
}

/// Choose once per run so both transports do the same application work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadMode {
    /// Write only the ID. The rest of the initialized buffer is sent unchanged.
    IdOnly,
    /// Generate the entire body from the run seed and event ID for bytewise verification.
    Seeded { seed: u64 },
}

impl PayloadMode {
    /// Write the little-endian ID and prepare the body in caller-owned storage.
    /// Both modes return the full planned length. A short buffer is left untouched.
    pub fn write_payload(
        self,
        event: ScheduledEvent,
        buffer: &mut [u8],
    ) -> Result<&[u8], WorkloadError> {
        let len = event.message.payload_len.get();
        let payload = buffer.get_mut(..len).ok_or(WorkloadError::BufferTooSmall)?;
        let (id, body) = payload.split_at_mut(size_of::<EventId>());
        id.copy_from_slice(&event.id.to_le_bytes());

        match self {
            Self::IdOnly => {}
            Self::Seeded { seed } => {
                // Restart for each event so retries and readers can regenerate the body.
                let mut state = seed ^ event.id;
                for chunk in body.chunks_mut(size_of::<u64>()) {
                    let bytes = splitmix64(&mut state).to_le_bytes();
                    chunk.copy_from_slice(&bytes[..chunk.len()]);
                }
            }
        }
        Ok(payload)
    }
}

// SplitMix64's fixed constants and arithmetic modulo 2^64 make payloads
// reproducible across platforms and debug/release builds.
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut word = *state;
    word = (word ^ (word >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    word = (word ^ (word >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    word ^ (word >> 31)
}

/// Repeat a message pattern at a fixed offered rate, independently of delivery.
/// A burst size of one gives steady traffic. The final burst can be shorter.
///
/// Round the event count down to whole events and the interval between bursts
/// down to whole nanoseconds. The first burst is due at zero. All events in
/// a burst share its scheduled time.
pub fn schedule(
    pattern: &[MessageSpec],
    duration_ns: u64,
    rate: EventRate,
    burst_size: NonZeroU32,
) -> Result<impl Iterator<Item = ScheduledEvent>, WorkloadError> {
    if pattern.is_empty() {
        return Err(WorkloadError::EmptyPattern);
    }

    // The rate cap guarantees count <= duration_ns. Widen before multiplying.
    let rate = u64::from(rate.0.get());
    let count = u128::from(duration_ns) * u128::from(rate) / u128::from(NANOS_PER_SECOND);
    let burst = u64::from(burst_size.get());
    let interval_ns = NANOS_PER_SECOND * burst / rate;

    // Advance time once per burst to avoid dividing every event ID by the burst size.
    let mut remaining = burst;
    let mut scheduled_ns = 0;
    Ok((0..count as u64)
        .zip(pattern.iter().copied().cycle())
        .map(move |(id, message)| {
            if remaining == 0 {
                scheduled_ns += interval_ns;
                remaining = burst;
            }
            remaining -= 1;

            ScheduledEvent {
                id,
                scheduled_ns,
                message,
            }
        }))
}

/// Replay entries in file order. Timestamps may repeat but must never decrease.
pub fn replay(trace: &[TraceEntry]) -> Result<impl Iterator<Item = ScheduledEvent>, WorkloadError> {
    if let Some(index) = trace
        .windows(2)
        .position(|pair| pair[1].scheduled_ns < pair[0].scheduled_ns)
    {
        return Err(WorkloadError::TimeWentBackwards(index + 1));
    }
    Ok(trace
        .iter()
        .enumerate()
        .map(|(index, entry)| ScheduledEvent {
            id: index as EventId,
            scheduled_ns: entry.scheduled_ns,
            message: entry.message,
        }))
}

/// Invalid benchmark inputs or insufficient payload storage.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum WorkloadError {
    #[error("payload length {0} must fit the event ID and be at most {MAX_PAYLOAD_BYTES} bytes")]
    InvalidPayloadLen(usize),
    #[error("event rate {0} must be between 1 and {NANOS_PER_SECOND} events per second")]
    InvalidRate(u32),
    #[error("a repeating workload needs at least one message")]
    EmptyPattern,
    #[error("trace time decreased at zero-based index {0}")]
    TimeWentBackwards(usize),
    #[error("buffer is too small for the planned payload")]
    BufferTooSmall,
}
