use super::measure::{Meter, Sample};
use super::{Error, MAX_PREPARED_EVENTS, clock_ns};
use serde::Serialize;
use std::hint::black_box;
use std::num::NonZeroU32;
use std::time::{Duration, Instant};
use titan_lab::runner::{Offer, OfferObservation};
use titan_lab::timing::OfferTimings;
use titan_lab::{
    EventRate, MessageSpec, PayloadMode, RunRequirement, RunSpec, Schedule, ScheduledEvent,
};
use titan_node::{ClientId, Topology};
use titan_protocol::MAX_PAYLOAD_BYTES;

#[derive(Serialize)]
pub(super) struct Phases {
    schedule: Sample,
    payload: Sample,
    verification: Sample,
    clock: Sample,
    histograms: Sample,
}

fn record(timings: &mut OfferTimings, event: ScheduledEvent, attempt_ns: u64) {
    timings.record(OfferObservation {
        offer: Offer {
            events: &[event],
            first_attempt_ns: attempt_ns,
            attempt_ns,
        },
        accepted: 1,
        is_retry: false,
    });
}

pub(super) fn measure_all(
    meter: &mut Meter,
    topology: &Topology,
    reader: ClientId,
    pattern: &[MessageSpec],
    mode: PayloadMode,
    duration: Duration,
) -> Result<Phases, Error> {
    let stride = pattern
        .iter()
        .map(|m| m.payload_len.get())
        .max()
        .ok_or(titan_lab::WorkloadError::EmptyPattern)?;
    // Repeat whole patterns so earlier sizes never get sampled more often.
    let batch = (MAX_PREPARED_EVENTS / pattern.len() * pattern.len()) as u64;
    // A one-nanosecond step advances the real schedule without waiting.
    // Only the separate paced run supplies evidence about generator lag.
    let schedule = Schedule::new(
        pattern,
        batch,
        EventRate::try_from(1_000_000_000)?,
        NonZeroU32::MIN,
    )?;
    let spec = RunSpec::new(topology, schedule, mode, RunRequirement::LocalVerification)?;
    let events: Vec<_> = spec.workload().into_iter().collect();
    let mut buffer = [0; MAX_PAYLOAD_BYTES];
    let schedule = meter.repeat("schedule", duration, batch, || {
        for event in spec.workload() {
            black_box(event);
        }
        Ok(())
    })?;
    let payload = meter.repeat("payload", duration, batch, || {
        for &event in &events {
            black_box(mode.write_payload(event, &mut buffer)?);
        }
        Ok(())
    })?;

    // Prepare actual messages once, so verification only pays for consuming
    // the bytes and generating the reader's independent expected sequence.
    let mut inputs = vec![0; stride * events.len()];
    for (&event, slot) in events.iter().zip(inputs.chunks_exact_mut(stride)) {
        mode.write_payload(event, slot)?;
    }
    let verification = meter.repeat("verification", duration, batch, || {
        let mut verifier = spec.verifier(reader)?;
        for (&event, slot) in events.iter().zip(inputs.chunks_exact(stride)) {
            let bytes = &slot[..event.message.payload_len.get()];
            verifier.verify(event.message.route_id, black_box(bytes))?;
        }
        verifier.finish().outcome()?;
        Ok(())
    })?;
    let origin = Instant::now();
    let clock = meter.repeat("clock", duration, batch, || {
        for _ in 0..batch {
            black_box(clock_ns(origin));
        }
        Ok(())
    })?;

    let mut timings = OfferTimings::default();
    let histograms = meter.repeat("histograms", duration, batch, || {
        for &event in &events {
            record(&mut timings, event, event.scheduled_ns + event.id);
        }
        Ok(())
    })?;
    black_box(&timings);
    Ok(Phases {
        schedule,
        payload,
        verification,
        clock,
        histograms,
    })
}
