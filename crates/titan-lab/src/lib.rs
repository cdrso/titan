//! Deterministic benchmark inputs shared by Titan and the reference transports.
//! Times are relative to the start of a run. Generating events never reads a clock.

mod artifacts;
mod evaluation;
mod run_spec;
pub mod runner;
pub mod timing;
pub mod udp;
pub mod verifier;

pub use artifacts::{
    evaluation_evidence, execution_evidence, histogram_evidence, run_evidence, write_run,
};
pub use evaluation::{EvaluationError, ParticipationError, evaluate_run};
pub use run_spec::{RunRequirement, RunSpec};
use serde::{Serialize, Serializer};
use std::num::{NonZeroU16, NonZeroU32};
use titan_node::RouteId;
use titan_protocol::MAX_PAYLOAD_BYTES;

const NANOS_PER_SECOND: u64 = 1_000_000_000;

fn serialize_outcome<E: Serialize, S: Serializer>(
    outcome: &Result<(), E>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    outcome.as_ref().err().serialize(serializer)
}

/// Zero-based position in the run across all routes. A retry keeps the same ID.
/// Each transport assigns its own sequence numbers independently.
pub type EventId = u64;

/// Message size in bytes, including the application ID in the first eight bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct EventRate(NonZeroU32);

impl EventRate {
    /// Target publications per second across all routes.
    pub fn get(self) -> u32 {
        self.0.get()
    }
}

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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MessageSpec {
    pub route_id: RouteId,
    pub payload_len: PayloadLen,
}

/// One recorded offer. [`Replay`] uses its position in the trace as its event ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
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

/// A lazy event stream with its nominal duration and maximum offer size.
///
/// Use [`RunSpec::workload`] for a benchmark or generate events directly with
/// [`Schedule::workload`] or [`Replay::workload`] for isolated tests.
/// Pass the workload to [`runner::run`] or inspect its events with
/// [`into_iter`](IntoIterator::into_iter). Iteration consumes the workload,
/// so a partially read schedule cannot be run.
pub struct Workload<I> {
    events: I,
    duration_ns: u64,
    max_burst: NonZeroU32,
}

impl<I: Iterator<Item = ScheduledEvent>> IntoIterator for Workload<I> {
    type Item = ScheduledEvent;
    type IntoIter = I;

    fn into_iter(self) -> I {
        self.events
    }
}

/// Choose once per run so both transports do the same application work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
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
                let chunks = body.chunks_mut(size_of::<u64>());
                for (chunk, bytes) in chunks.zip(seeded_words(seed, event.id)) {
                    chunk.copy_from_slice(&bytes[..chunk.len()]);
                }
            }
        }
        Ok(payload)
    }
}

// Restart for each event so retries and readers can regenerate the body.
fn seeded_words(seed: u64, id: EventId) -> impl Iterator<Item = [u8; 8]> {
    let mut state = seed ^ id;
    std::iter::repeat_with(move || splitmix64(&mut state).to_le_bytes())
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

/// A repeating message pattern offered at a fixed rate, independently of delivery.
/// A burst size of one gives steady traffic. The final burst can be shorter.
#[derive(Serialize)]
#[serde(tag = "kind", rename = "schedule")]
pub struct Schedule<'a> {
    pattern: &'a [MessageSpec],
    duration_ns: u64,
    rate: EventRate,
    burst_size: NonZeroU32,
}

impl<'a> Schedule<'a> {
    /// Schedule a nonempty pattern for the given duration at a rate shared by all routes.
    pub fn new(
        pattern: &'a [MessageSpec],
        duration_ns: u64,
        rate: EventRate,
        burst_size: NonZeroU32,
    ) -> Result<Self, WorkloadError> {
        if pattern.is_empty() {
            return Err(WorkloadError::EmptyPattern);
        }
        Ok(Self {
            pattern,
            duration_ns,
            rate,
            burst_size,
        })
    }

    fn event_count(&self) -> u64 {
        // The rate cap guarantees count <= duration_ns. Widen before multiplying.
        let count = u128::from(self.duration_ns) * u128::from(self.rate.get());
        (count / u128::from(NANOS_PER_SECOND)) as u64
    }

    /// Generate an independent sequence starting at event zero.
    ///
    /// Round the event count down to whole events and the interval between bursts
    /// down to whole nanoseconds. The first burst is due at zero. All events in
    /// a burst share its scheduled time.
    pub fn workload(&self) -> Workload<impl Iterator<Item = ScheduledEvent> + use<'a>> {
        let rate = u64::from(self.rate.get());
        let burst = u64::from(self.burst_size.get());
        let interval_ns = NANOS_PER_SECOND * burst / rate;

        // Advance time once per burst to avoid dividing every event ID by the burst size.
        let mut remaining = burst;
        let mut scheduled_ns = 0;
        let ids = 0..self.event_count();
        let events = ids
            .zip(self.pattern.iter().copied().cycle())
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
            });
        Workload {
            events,
            duration_ns: self.duration_ns,
            max_burst: self.burst_size,
        }
    }
}

/// A validated trace replayed in file order. Tied events keep their timestamp
/// even when split across offers of at most `max_burst` events each.
/// Serialization embeds every trace entry in its original order.
#[derive(Serialize)]
#[serde(tag = "kind", rename = "replay")]
pub struct Replay<'a> {
    trace: &'a [TraceEntry],
    duration_ns: u64,
    max_burst: NonZeroU32,
}

impl<'a> Replay<'a> {
    /// Check once that timestamps are nondecreasing and fall within `0..duration_ns`.
    pub fn new(
        trace: &'a [TraceEntry],
        duration_ns: u64,
        max_burst: NonZeroU32,
    ) -> Result<Self, WorkloadError> {
        let mut previous_ns = 0;
        for (index, entry) in trace.iter().enumerate() {
            if entry.scheduled_ns < previous_ns {
                return Err(WorkloadError::TimeWentBackwards(index));
            }
            if entry.scheduled_ns >= duration_ns {
                return Err(WorkloadError::OutsideDuration {
                    index,
                    scheduled_ns: entry.scheduled_ns,
                    duration_ns,
                });
            }
            previous_ns = entry.scheduled_ns;
        }
        Ok(Self {
            trace,
            duration_ns,
            max_burst,
        })
    }

    /// Start at the first entry with an independent iterator over the validated trace.
    pub fn workload(&self) -> Workload<impl Iterator<Item = ScheduledEvent> + use<'a>> {
        let events = self
            .trace
            .iter()
            .enumerate()
            .map(|(index, entry)| ScheduledEvent {
                id: index as EventId,
                scheduled_ns: entry.scheduled_ns,
                message: entry.message,
            });
        Workload {
            events,
            duration_ns: self.duration_ns,
            max_burst: self.max_burst,
        }
    }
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
    #[error("workload references route {0}, which is absent from the topology")]
    UnknownRoute(RouteId),
    #[error("trace time decreased at zero-based index {0}")]
    TimeWentBackwards(usize),
    #[error("trace entry {index} at {scheduled_ns} ns falls outside 0..{duration_ns} ns")]
    OutsideDuration {
        index: usize,
        scheduled_ns: u64,
        duration_ns: u64,
    },
    #[error("buffer is too small for the planned payload")]
    BufferTooSmall,
}
