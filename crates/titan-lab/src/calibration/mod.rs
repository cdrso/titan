//! Calibrate a single publisher and local reader on the same thread.

mod components;
mod measure;
mod report;

use super::{ValidationError, read_manifest};
use clap::{Args, builder::TypedValueParser};
use std::fs::{self, File};
use std::hint::black_box;
use std::io;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use titan_lab::runner::{self, Offer, OfferFailure, RunError, RunStats, TransportAdapter};
use titan_lab::timing::OfferTimings;
use titan_lab::verifier::{ReaderReport, ReaderVerifier, VerificationError};
use titan_lab::{
    EventRate, MessageSpec, PayloadLen, PayloadMode, RunRequirement, RunSpec, Schedule,
    ScheduledEvent, WorkloadError,
};
use titan_node::{ClientId, RouteId};
use titan_protocol::MAX_PAYLOAD_BYTES;

// Bound the isolated verifier's prepared payloads to 4 MiB at the current
// maximum payload length. This is a working set choice for calibration.
const MAX_PREPARED_EVENTS: usize = 4096;

#[derive(Args)]
pub(super) struct Options {
    /// Topology containing the single-reader route to measure.
    #[arg(long)]
    manifest: PathBuf,
    /// New directory for this experiment. Its parent must exist.
    #[arg(long)]
    output: PathBuf,
    /// Route to exercise. Readers on all other routes remain idle.
    #[arg(long)]
    route: RouteId,
    /// Payload size or repeating pattern of up to 4096 comma-separated sizes, including the ID.
    #[arg(long, value_delimiter = ',', required = true,
        value_parser = str::parse::<usize>.try_map(PayloadLen::try_from))]
    bytes: Vec<PayloadLen>,
    /// Generate and check the whole payload. Omit for ID-only mode.
    #[arg(long)]
    seed: Option<u64>,
    /// Events per second for the target run.
    #[arg(long, value_parser = str::parse::<u32>.try_map(EventRate::try_from))]
    rate: EventRate,
    /// Target publications (at least two). Both runs use the same nominal duration.
    #[arg(long)]
    events: NonZeroU32,
    /// Minimum measurement time per isolated component, excluding warmup.
    #[arg(long, default_value = "250")]
    sample_ms: NonZeroU32,
    /// Extra rate in percent. A positive reserve must add at least one event.
    /// Zero skips the second run.
    #[arg(long)]
    headroom_percent: u32,
    /// Maximum delay from schedule to first attempt in either run.
    #[arg(long)]
    max_lag_ns: u64,
    /// Pause once halfway through the target run to test lag detection.
    #[arg(long)]
    stall_ns: Option<NonZeroU64>,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error(transparent)]
    Manifest(#[from] ValidationError),
    #[error(transparent)]
    Workload(#[from] WorkloadError),
    #[error(transparent)]
    Verification(#[from] VerificationError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("route {0} must have exactly one reader for local calibration")]
    Fanout(RouteId),
    #[error("calibration supports at most {0} sizes in a repeating pattern")]
    PatternTooLong(usize),
    #[error("paced calibration requires at least two events")]
    TooFewEvents,
    #[error("headroom schedules no additional events, increase --events or --headroom-percent")]
    NoExtraEvents,
    #[error("headroom rate {0} exceeds the supported event rate")]
    HeadroomRate(u64),
}

fn clock_ns(origin: Instant) -> u64 {
    origin.elapsed().as_nanos().try_into().unwrap_or(u64::MAX)
}

// Synchronous delivery measures both roles on one thread. Distributed runs
// need a separate calibration with their actual CPU budget and fan-out.
struct Local<I> {
    mode: PayloadMode,
    buffer: [u8; MAX_PAYLOAD_BYTES],
    reader: ReaderVerifier<I>,
    completed: u64,
}

impl<I: Iterator<Item = ScheduledEvent>> Local<I> {
    fn deliver(&mut self, event: ScheduledEvent) -> Result<(), VerificationError> {
        let payload = self
            .mode
            .write_payload(event, &mut self.buffer)
            .expect("the buffer holds every valid payload length");
        // Keep the consumer independent of the stores that produced its input.
        self.reader
            .verify(event.message.route_id, black_box(payload))?;
        self.completed += 1;
        Ok(())
    }

    fn finish(self) -> ReaderReport {
        self.reader.finish()
    }
}

impl<I: Iterator<Item = ScheduledEvent>> TransportAdapter for Local<I> {
    type Error = VerificationError;

    fn offer(&mut self, offer: Offer<'_>) -> Result<usize, OfferFailure<Self::Error>> {
        for (accepted, &event) in offer.events.iter().enumerate() {
            self.deliver(event)
                .map_err(|error| OfferFailure { accepted, error })?;
        }
        Ok(offer.events.len())
    }

    fn poll(&mut self) -> Result<u64, Self::Error> {
        Ok(self.completed)
    }
}

// Round up a fractional rate so the requested reserve is never rounded away.
// EventRate is at most 1e9, so even the largest u32 percentage fits in u64.
fn headroom_rate(rate: EventRate, percent: u32) -> Result<Option<EventRate>, Error> {
    if percent == 0 {
        return Ok(None);
    }
    let required = (u64::from(rate.get()) * (100 + u64::from(percent))).div_ceil(100);
    let rate = u32::try_from(required)
        .ok()
        .and_then(|rate| EventRate::try_from(rate).ok())
        .ok_or(Error::HeadroomRate(required))?;
    Ok(Some(rate))
}

pub(super) fn run(options: Options) -> Result<bool, Error> {
    let topology = read_manifest(File::open(&options.manifest)?)?;
    let route = topology
        .routes()
        .iter()
        .find(|r| r.id == options.route)
        .ok_or(WorkloadError::UnknownRoute(options.route))?;
    let &[reader] = route.readers.as_slice() else {
        return Err(Error::Fanout(route.id));
    };
    if options.bytes.len() > MAX_PREPARED_EVENTS {
        return Err(Error::PatternTooLong(MAX_PREPARED_EVENTS));
    }
    // The first event is due immediately, so it alone cannot exercise pacing.
    if options.events.get() < 2 {
        return Err(Error::TooFewEvents);
    }
    let mode = options
        .seed
        .map_or(PayloadMode::IdOnly, |seed| PayloadMode::Seeded { seed });
    let pattern: Vec<_> = options
        .bytes
        .iter()
        .map(|&payload_len| MessageSpec {
            route_id: route.id,
            payload_len,
        })
        .collect();
    // Schedule rounds the event count down. Round duration up to retain every
    // requested target event, then use that same duration for both runs.
    let duration_ns =
        (u64::from(options.events.get()) * 1_000_000_000).div_ceil(u64::from(options.rate.get()));
    let spec = |rate| {
        let schedule = Schedule::new(&pattern, duration_ns, rate, NonZeroU32::MIN)?;
        RunSpec::new(&topology, schedule, mode, RunRequirement::LocalVerification)
    };
    let target = spec(options.rate)?;
    let headroom = headroom_rate(options.rate, options.headroom_percent)?
        .map(spec)
        .transpose()?;
    if headroom
        .as_ref()
        .is_some_and(|run| run.planned_events() <= target.planned_events())
    {
        return Err(Error::NoExtraEvents);
    }

    fs::create_dir(&options.output)?;
    let mut meter = measure::Meter::new();
    let phases = components::measure_all(
        &mut meter,
        &topology,
        reader,
        &pattern,
        mode,
        Duration::from_millis(options.sample_ms.get().into()),
    )?;
    let target = run_paced(&mut meter, "target", target, reader, options.stall_ns)?;
    let headroom = headroom
        .map(|spec| run_paced(&mut meter, "headroom", spec, reader, None))
        .transpose()?;
    report::write(
        &options,
        duration_ns,
        phases,
        target,
        headroom,
        meter.counter_error(),
    )
}

struct PacedRun<'a> {
    spec: RunSpec<'a, Schedule<'a>>,
    sample: measure::Sample,
    execution: Result<RunStats, RunError<VerificationError>>,
    timings: OfferTimings,
    reports: Vec<ReaderReport>,
    stall_injected: bool,
}

fn run_paced<'a>(
    meter: &mut measure::Meter,
    phase: &str,
    spec: RunSpec<'a, Schedule<'a>>,
    reader: ClientId,
    stall_ns: Option<NonZeroU64>,
) -> Result<PacedRun<'a>, Error> {
    let mut local = Local {
        mode: spec.payload_mode(),
        buffer: [0; MAX_PAYLOAD_BYTES],
        reader: spec.verifier(reader)?,
        completed: 0,
    };
    let mut timings = OfferTimings::default();
    let workload = spec.workload();
    let midpoint = spec.planned_events() / 2;
    let mut stall_injected = false;
    let origin = Instant::now();
    let (sample, execution) = meter.measure(phase, || {
        let result = runner::run(
            workload,
            || clock_ns(origin),
            &mut local,
            |observation| {
                let sent = observation.offer.events[0].id + 1;
                timings.record(observation);
                if sent == midpoint
                    && let Some(stall) = stall_ns
                {
                    std::thread::sleep(Duration::from_nanos(stall.get()));
                    stall_injected = true;
                }
            },
        );
        (local.completed, result)
    })?;

    let mut reports = vec![local.finish()];
    // Idle routes still participate in correctness checks, outside the timer.
    for idle in spec.readers().filter(|&id| id != reader) {
        reports.push(spec.verifier(idle)?.finish());
    }
    Ok(PacedRun {
        spec,
        sample,
        execution,
        timings,
        reports,
        stall_injected,
    })
}
