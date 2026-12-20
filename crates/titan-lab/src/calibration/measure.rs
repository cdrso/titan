//! One thread, one interval per phase. No counter reads in the event loop.

use super::Error;
use perf_event::{Builder, Counter, Group, events::Hardware};
use serde::Serialize;
use std::io;
use std::time::{Duration, Instant};

const WARMUP_BATCHES: usize = 3;
const CLOCK_CHECK_INTERVAL: Duration = Duration::from_millis(1);

struct Counters {
    group: Group,
    cycles: Counter,
    instructions: Counter,
}

impl Counters {
    fn open() -> io::Result<Self> {
        // The default scope is the calling thread, excluding kernel and hypervisor.
        let mut group = Group::new()?;
        let cycles = Builder::new()
            .group(&mut group)
            .kind(Hardware::CPU_CYCLES)
            .build()?;
        let instructions = Builder::new()
            .group(&mut group)
            .kind(Hardware::INSTRUCTIONS)
            .build()?;
        Ok(Self {
            group,
            cycles,
            instructions,
        })
    }

    fn start(&mut self) -> io::Result<()> {
        self.group.reset()?;
        self.group.enable()
    }

    fn stop(&mut self) -> io::Result<(u64, u64)> {
        self.group.disable()?;
        let counts = self.group.read()?;
        if counts.time_running() == 0 || counts.time_running() != counts.time_enabled() {
            return Err(io::Error::other(
                "performance counters did not cover the full interval",
            ));
        }
        Ok((counts[&self.cycles], counts[&self.instructions]))
    }
}

#[derive(Serialize)]
pub(super) struct Sample {
    events: u64,
    elapsed_ns: u128,
    events_per_second: f64,
    cycles_per_event: Option<f64>,
    instructions_per_event: Option<f64>,
}

// Wall time remains useful without counters. Retain the first failure so
// the report explains why this and subsequent phases lack hardware counts.
pub(super) struct Meter {
    counters: io::Result<Counters>,
}

impl Meter {
    pub fn new() -> Self {
        Self {
            counters: Counters::open(),
        }
    }

    pub fn counter_error(&self) -> Option<&io::Error> {
        self.counters.as_ref().err()
    }

    fn with_counters<T>(
        &mut self,
        phase: &str,
        action: impl FnOnce(&mut Counters) -> io::Result<T>,
    ) -> Option<T> {
        match action(self.counters.as_mut().ok()?) {
            Ok(value) => Some(value),
            Err(error) => {
                self.counters = Err(io::Error::other(format!("{phase}: {error}")));
                None
            }
        }
    }

    pub fn measure<T>(
        &mut self,
        phase: &str,
        work: impl FnOnce() -> (u64, T),
    ) -> io::Result<(Sample, T)> {
        self.with_counters(phase, Counters::start);
        let start = Instant::now();
        let (events, output) = work();
        let elapsed = start.elapsed();
        let counts = self.with_counters(phase, Counters::stop);
        if elapsed.is_zero() {
            return Err(io::Error::other(
                "measurement shorter than clock resolution",
            ));
        }
        let per_event = |count: u64| (events > 0).then(|| count as f64 / events as f64);
        let sample = Sample {
            events,
            elapsed_ns: elapsed.as_nanos(),
            events_per_second: events as f64 / elapsed.as_secs_f64(),
            cycles_per_event: counts.and_then(|(cycles, _)| per_event(cycles)),
            instructions_per_event: counts.and_then(|(_, instructions)| per_event(instructions)),
        };
        Ok((sample, output))
    }

    // Aim for a millisecond of work between deadline checks. On hosts where
    // Instant needs a syscall, even a check every 4096 events can bias the
    // isolated scheduler measurement. The warmup also touches input buffers.
    pub fn repeat(
        &mut self,
        phase: &str,
        duration: Duration,
        batch_size: u64,
        mut batch: impl FnMut() -> Result<(), Error>,
    ) -> Result<Sample, Error> {
        // A slow warmup would increase the frequency of clock reads throughout
        // the sample. Only use the fastest batch to choose the check interval.
        let mut fastest = Duration::MAX;
        for _ in 0..WARMUP_BATCHES {
            let start = Instant::now();
            batch()?;
            fastest = fastest.min(start.elapsed());
        }
        let batches_per_check =
            (CLOCK_CHECK_INTERVAL.as_nanos() / fastest.as_nanos().max(1)).max(1);
        let (sample, result) = self.measure(phase, || {
            let start = Instant::now();
            let mut events = 0;
            loop {
                for _ in 0..batches_per_check {
                    if let Err(error) = batch() {
                        return (events, Err(error));
                    }
                    events += batch_size;
                }
                if start.elapsed() >= duration {
                    return (events, Ok(()));
                }
            }
        })?;
        result.map(|()| sample)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_counter_failure_when_measuring_again_then_wall_time_and_the_first_error_survive() {
        let mut meter = Meter::new();
        // On restricted hosts opening the group may already have failed.
        let first = meter
            .counter_error()
            .map(ToString::to_string)
            .unwrap_or_else(|| "payload: read failed".to_owned());

        meter.with_counters("payload", |_| Err::<(), _>(io::Error::other("read failed")));
        assert_eq!(meter.with_counters("verification", |_| Ok(())), None);
        let (sample, ()) = meter
            .measure("clock", || {
                std::thread::sleep(Duration::from_millis(1));
                (1, ())
            })
            .unwrap();

        assert_eq!(meter.counter_error().unwrap().to_string(), first);
        assert!(sample.elapsed_ns > 0);
        assert_eq!(sample.cycles_per_event, None);
        assert_eq!(sample.instructions_per_event, None);
    }
}
