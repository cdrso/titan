//! Drive an open-loop workload against a transport or a scripted test double.

use crate::{NANOS_PER_SECOND, ScheduledEvent, Workload};
use serde::{Serialize, Serializer};
use std::fmt::Display;

// Allow late sends to catch up, then bound the wait for outstanding replies.
const SEND_GRACE_NS: u64 = NANOS_PER_SECOND / 10;
const DRAIN_NS: u64 = 3 * NANOS_PER_SECOND;

/// One attempt to send a burst or its outstanding suffix. All times are
/// relative to the start of the run and stay outside the message payload.
#[derive(Debug, Clone, Copy)]
pub struct Offer<'a> {
    /// Events sharing one scheduled time, in their original order.
    pub events: &'a [ScheduledEvent],
    /// When the runner first offered this burst, including any blocked attempt.
    pub first_attempt_ns: u64,
    /// When the runner made this particular attempt.
    pub attempt_ns: u64,
}

/// One offer and the progress the transport reported for that attempt.
#[derive(Debug)]
pub struct OfferObservation<'a> {
    /// The exact events and timestamps passed to the transport.
    pub offer: Offer<'a>,
    /// Number of events accepted from the start of this offer, possibly zero.
    pub accepted: usize,
    /// True when retrying the pending part of a burst. Consecutive attempts
    /// can have identical timestamps, even across burst boundaries.
    pub is_retry: bool,
}

/// A terminal failure can occur after part of an offer has been accepted.
#[derive(Debug, thiserror::Error, PartialEq, Eq, Serialize)]
#[error("offer failed after accepting {accepted} events: {error}")]
#[serde(bound(serialize = "E: Display"))]
pub struct OfferFailure<E> {
    /// Number of consecutive events accepted from the start of this offer.
    pub accepted: usize,
    /// The transport's original error.
    #[source]
    #[serde(serialize_with = "serialize_error")]
    pub error: E,
}

fn serialize_error<S: Serializer>(error: &impl Display, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(error)
}

/// Both operations must return promptly so the runner can enforce deadlines.
pub trait TransportAdapter {
    /// The adapter's native error type.
    type Error;

    /// Return the number of consecutive events accepted from the start of the slice.
    /// A short count, including zero, allows retrying the remainder after polling.
    /// Return an error only when the run must stop.
    fn offer(&mut self, offer: Offer<'_>) -> Result<usize, OfferFailure<Self::Error>>;

    /// Advance replies and return the cumulative count of completed events.
    /// An event with multiple required readers counts once when all have finished.
    /// The count may stay the same but must never decrease or exceed the number accepted.
    fn poll(&mut self) -> Result<u64, Self::Error>;
}

/// Counts for a single run, including any work completed during grace and drain.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct RunStats {
    /// Events accepted by the transport.
    pub accepted: u64,
    /// Events completed across all required readers.
    pub completed: u64,
    /// Offers that accepted fewer events than requested, including zero.
    pub partial_offers: u64,
    /// Time beyond the nominal duration at the end of sending, or at the last
    /// valid clock reading if sending failed.
    pub overrun_ns: u64,
}

/// A failed run and its last known progress.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("{cause} ({stats:?})")]
pub struct RunError<E> {
    /// Why the run failed.
    #[source]
    pub cause: RunFailure<E>,
    /// Counts include valid partial offers and the last valid poll.
    /// All counters are zero if setup failed before the run began.
    pub stats: RunStats,
}

/// Reasons a run cannot contribute a successful benchmark result.
///
/// Serialization preserves the failure kind and details. Transport errors
/// in failed offers and polls are recorded as their display text.
#[derive(Debug, thiserror::Error, PartialEq, Eq, Serialize)]
#[serde(
    tag = "kind",
    content = "details",
    rename_all = "snake_case",
    bound(serialize = "E: Display")
)]
pub enum RunFailure<E> {
    #[error("the run clock moved backwards")]
    ClockWentBackwards,
    #[error("cannot reserve storage for a burst of {0} events")]
    BurstAllocation(usize),
    #[error("transport accepted {accepted} events from an offer of {offered}")]
    InvalidAcceptance { offered: usize, accepted: usize },
    /// The reported count fell outside the inclusive range from completed to accepted.
    #[error("transport reported an invalid cumulative completion count of {reported}")]
    InvalidCompletion { reported: u64 },
    #[error("{0}")]
    Offer(#[source] OfferFailure<E>),
    #[error("poll failed: {0}")]
    Poll(
        #[source]
        #[serde(serialize_with = "serialize_error")]
        E,
    ),
    #[error("send grace expired with events still pending")]
    SendDeadline,
    #[error("completion count differs from the number accepted")]
    CompletionMismatch,
}

/// Execute a workload from a [schedule](crate::Schedule) or [trace](crate::Replay).
/// Supply a monotonic nanosecond clock. The first reading defines time zero.
///
/// A late wakeup never shifts the schedule. Offers may start until 100 ms
/// after the nominal duration. Once sending stops, the drain has 3 s to poll
/// for outstanding replies. Each call must start strictly before its deadline.
/// Its result still counts if the call returns after the deadline.
/// A terminal adapter error stops the run immediately, without retries or drain.
///
/// The runner calls `record` after validating each acceptance count, including
/// progress reported with a terminal error. Invalid counts fail the run before
/// calling `record`. The callback runs inline, so its work can delay the
/// next attempt. Pass `|_| {}` to run without instrumentation.
pub fn run<A: TransportAdapter>(
    workload: Workload<impl Iterator<Item = ScheduledEvent>>,
    clock_ns: impl FnMut() -> u64,
    transport: &mut A,
    record: impl FnMut(OfferObservation<'_>),
) -> Result<RunStats, RunError<A::Error>> {
    let mut stats = RunStats::default();
    match execute(workload, clock_ns, transport, record, &mut stats) {
        Ok(()) => Ok(stats),
        Err(cause) => Err(RunError { cause, stats }),
    }
}

fn poll<A: TransportAdapter>(
    transport: &mut A,
    stats: &mut RunStats,
) -> Result<(), RunFailure<A::Error>> {
    let reported = transport.poll().map_err(RunFailure::Poll)?;
    if !(stats.completed..=stats.accepted).contains(&reported) {
        return Err(RunFailure::InvalidCompletion { reported });
    }
    stats.completed = reported;
    Ok(())
}

fn execute<A: TransportAdapter>(
    workload: Workload<impl Iterator<Item = ScheduledEvent>>,
    mut clock_ns: impl FnMut() -> u64,
    transport: &mut A,
    mut record: impl FnMut(OfferObservation<'_>),
    stats: &mut RunStats,
) -> Result<(), RunFailure<A::Error>> {
    let duration_ns = workload.duration_ns;
    let mut bursts = Bursts::new(workload)?;
    let start_ns = clock_ns();
    let mut previous_ns = start_ns;
    let mut elapsed = || {
        let now_ns = clock_ns();
        if now_ns < previous_ns {
            return Err(RunFailure::ClockWentBackwards);
        }
        previous_ns = now_ns;
        Ok(now_ns - start_ns)
    };
    // Keep failed runs measurable without an extra clock read on the error path.
    let mut send_time = |stats: &mut RunStats| {
        let now = elapsed()?;
        stats.overrun_ns = now.saturating_sub(duration_ns);
        Ok(now)
    };

    // Keep the burst buffer and recorder alive through the drain so their
    // cleanup time stays out of the send overrun.
    let send_result = drive_offers(
        &mut bursts,
        &mut send_time,
        transport,
        A::offer,
        poll,
        &mut record,
        stats,
    );
    // A missed send deadline still allows outstanding replies to arrive.
    if !matches!(send_result, Ok(()) | Err(RunFailure::SendDeadline)) {
        return send_result;
    }

    // Clock and poll errors interrupt the drain immediately. Otherwise a missed
    // send deadline takes precedence over a completion mismatch.
    let drain_start = send_time(stats)?;
    while stats.completed < stats.accepted && elapsed()? - drain_start < DRAIN_NS {
        poll(transport, stats)?;
    }
    send_result?;
    if stats.completed != stats.accepted {
        return Err(RunFailure::CompletionMismatch);
    }
    Ok(())
}

struct Bursts<I: Iterator> {
    events: std::iter::Peekable<I>,
    batch: Vec<ScheduledEvent>,
    limit: usize,
    duration_ns: u64,
}

impl<I: Iterator<Item = ScheduledEvent>> Bursts<I> {
    fn new<E>(workload: Workload<I>) -> Result<Self, RunFailure<E>> {
        let Workload {
            events,
            duration_ns,
            max_burst,
        } = workload;
        let limit = max_burst.get() as usize;
        let capacity = events.size_hint().1.map_or(limit, |count| count.min(limit));
        let mut batch = Vec::new();
        batch
            .try_reserve_exact(capacity)
            .map_err(|_| RunFailure::BurstAllocation(capacity))?;
        Ok(Self {
            events: events.peekable(),
            batch,
            limit,
            duration_ns,
        })
    }

    // Events with the same scheduled time share a burst up to the configured limit.
    fn next_burst(&mut self) -> Option<(u64, &[ScheduledEvent])> {
        let first = self.events.next()?;
        self.batch.clear();
        self.batch.push(first);
        while self.batch.len() < self.limit {
            let Some(next) = self
                .events
                .next_if(|e| e.scheduled_ns == first.scheduled_ns)
            else {
                break;
            };
            self.batch.push(next);
        }
        Some((first.scheduled_ns, &self.batch))
    }
}

// Drive one ordered stream. The caller decides how to make progress while
// waiting or retrying, and whether to wait for replies after sending.
fn drive_offers<P, E>(
    bursts: &mut Bursts<impl Iterator<Item = ScheduledEvent>>,
    mut send_time: impl FnMut(&mut RunStats) -> Result<u64, RunFailure<E>>,
    publisher: &mut P,
    mut send: impl FnMut(&mut P, Offer<'_>) -> Result<usize, OfferFailure<E>>,
    mut progress: impl FnMut(&mut P, &mut RunStats) -> Result<(), RunFailure<E>>,
    record: &mut impl FnMut(OfferObservation<'_>),
    stats: &mut RunStats,
) -> Result<(), RunFailure<E>> {
    let duration_ns = bursts.duration_ns;
    let deadline_ns = duration_ns.saturating_add(SEND_GRACE_NS);
    while let Some((scheduled_ns, mut pending)) = bursts.next_burst() {
        let mut now = send_time(stats)?;
        while now < scheduled_ns {
            progress(publisher, stats)?;
            now = send_time(stats)?;
        }
        // During grace every burst is already due. Keep making progress between sends.
        if now >= duration_ns && now < deadline_ns {
            progress(publisher, stats)?;
            now = send_time(stats)?;
        }
        let first_attempt_ns = now;
        let mut is_retry = false;
        while !pending.is_empty() {
            if now >= deadline_ns {
                return Err(RunFailure::SendDeadline);
            }
            let offer = Offer {
                events: pending,
                first_attempt_ns,
                attempt_ns: now,
            };
            let result = send(publisher, offer);
            let accepted = record_offer(offer, result, is_retry, stats, record)?;
            pending = &pending[accepted..];
            if !pending.is_empty() {
                is_retry = true;
                progress(publisher, stats)?;
                now = send_time(stats)?;
            }
        }
    }
    Ok(())
}

// A terminal failure can still report a valid accepted prefix.
fn record_offer<E>(
    offer: Offer<'_>,
    result: Result<usize, OfferFailure<E>>,
    is_retry: bool,
    stats: &mut RunStats,
    record: &mut impl FnMut(OfferObservation<'_>),
) -> Result<usize, RunFailure<E>> {
    let accepted = match &result {
        Ok(count) => *count,
        Err(failure) => failure.accepted,
    };
    let offered = offer.events.len();
    if accepted > offered {
        return Err(RunFailure::InvalidAcceptance { offered, accepted });
    }
    stats.accepted += accepted as u64;
    stats.partial_offers += u64::from(accepted < offered);
    record(OfferObservation {
        offer,
        accepted,
        is_retry,
    });
    result.map_err(RunFailure::Offer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EventRate, MessageSpec, PayloadLen, Schedule};
    use std::num::NonZeroU32;
    use titan_node::RouteId;

    #[test]
    fn given_no_replies_when_a_retry_succeeds_then_sending_finishes() {
        fn send(writable: &mut bool, offer: Offer<'_>) -> Result<usize, OfferFailure<()>> {
            if *writable {
                Ok(offer.events.len())
            } else {
                Ok(0)
            }
        }

        fn make_writable(writable: &mut bool, _: &mut RunStats) -> Result<(), RunFailure<()>> {
            *writable = true;
            Ok(())
        }

        let pattern = [MessageSpec {
            route_id: RouteId::MIN,
            payload_len: PayloadLen::try_from(8).unwrap(),
        }];
        let rate = EventRate::try_from(1).unwrap();
        let schedule = Schedule::new(&pattern, NANOS_PER_SECOND, rate, NonZeroU32::MIN).unwrap();
        let mut bursts = Bursts::new::<()>(schedule.workload()).unwrap();
        let mut times = [0, 1].into_iter();
        let clock = |_: &mut RunStats| Ok(times.next().expect("unexpected clock read"));
        let mut writable = false;
        let mut accepted_per_attempt = Vec::new();
        let mut record = |observation: OfferObservation<'_>| {
            accepted_per_attempt.push(observation.accepted);
        };
        let mut stats = RunStats::default();

        drive_offers(
            &mut bursts,
            clock,
            &mut writable,
            send,
            make_writable,
            &mut record,
            &mut stats,
        )
        .unwrap();

        assert_eq!(accepted_per_attempt, [0, 1]);
        assert_eq!(stats.partial_offers, 1);
        assert_eq!(stats.accepted, 1);
        assert_eq!(stats.completed, 0);
    }
}
