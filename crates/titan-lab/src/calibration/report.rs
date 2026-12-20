//! Evaluate both runs under one lag budget and publish the experiment last.

use super::{Error, Options, PacedRun, components::Phases, measure::Sample};
use serde::Serialize;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::num::{NonZeroU32, NonZeroU64};
use titan_lab::{evaluate_run, write_run};

const CALIBRATION_FORMAT_VERSION: u32 = 1;

#[derive(Serialize)]
struct Limits {
    max_lag_ns: u64,
    max_overrun_ns: u64,
}

impl Limits {
    fn new(max_lag_ns: u64, duration_ns: u64) -> Self {
        // A final clock read can cross the deadline. Allow 0.1% of the
        // nominal duration so a generous lag budget cannot hide overload
        // in a short run. Revisit this pilot tolerance on the trial hosts.
        const OVERRUN_DIVISOR: u64 = 1_000;
        Self {
            max_lag_ns,
            max_overrun_ns: duration_ns / OVERRUN_DIVISOR,
        }
    }

    fn check(&self, correct: bool, lag_ns: Option<u64>, overrun_ns: Option<u64>) -> Checks {
        Checks {
            correct,
            lag_ok: lag_ns.is_some_and(|ns| ns <= self.max_lag_ns),
            capacity_ok: overrun_ns.is_some_and(|ns| ns <= self.max_overrun_ns),
        }
    }

    fn assess(&self, run: &PacedRun<'_>) -> Checks {
        self.check(
            evaluate_run(&run.spec, &run.execution, &run.timings, &run.reports).is_ok(),
            run.timings.first_attempt_lag.max_ns(),
            // A failed send can only tell us the overrun of the partial run.
            run.execution.as_ref().ok().map(|stats| stats.overrun_ns),
        )
    }
}

#[derive(Serialize)]
struct Checks {
    correct: bool,
    lag_ok: bool,
    capacity_ok: bool,
}

impl Checks {
    fn passed(&self) -> bool {
        self.correct && self.lag_ok && self.capacity_ok
    }
}

#[derive(Serialize)]
struct Assessment {
    target: Checks,
    headroom: Option<Checks>,
    stall_injected: bool,
}

impl Assessment {
    fn eligible(&self) -> bool {
        // Even a pause shorter than the interval between offers is a diagnostic.
        !self.stall_injected
            && self.target.passed()
            && self.headroom.as_ref().is_none_or(Checks::passed)
    }
}

pub(super) fn write(
    options: &Options,
    duration_ns: u64,
    components: Phases,
    target: PacedRun<'_>,
    headroom: Option<PacedRun<'_>>,
    counter_error: Option<&io::Error>,
) -> Result<bool, Error> {
    #[derive(Serialize)]
    struct Report {
        format_version: u32,
        sample_ms: NonZeroU32,
        headroom_percent: u32,
        #[serde(flatten)]
        limits: Limits,
        stall_ns: Option<NonZeroU64>,
        counter_scope: &'static str,
        counter_error: Option<String>,
        components: Phases,
        target: Sample,
        headroom: Option<Sample>,
        assessment: Assessment,
        eligible: bool,
    }

    let save = |name, run: &PacedRun<'_>| {
        write_run(
            &options.output.join(name),
            &run.spec,
            &run.execution,
            &run.timings,
            &run.reports,
        )
    };
    save("target", &target)?;
    if let Some(run) = &headroom {
        save("headroom", run)?;
    }

    let limits = Limits::new(options.max_lag_ns, duration_ns);
    let assessment = Assessment {
        target: limits.assess(&target),
        headroom: headroom.as_ref().map(|run| limits.assess(run)),
        stall_injected: target.stall_injected,
    };
    let eligible = assessment.eligible();
    let report = Report {
        format_version: CALIBRATION_FORMAT_VERSION,
        sample_ms: options.sample_ms,
        headroom_percent: options.headroom_percent,
        limits,
        stall_ns: options.stall_ns,
        counter_scope: "calling_thread_user_space",
        counter_error: counter_error.map(ToString::to_string),
        components,
        target: target.sample,
        headroom: headroom.map(|run| run.sample),
        assessment,
        eligible,
    };
    let partial = options.output.join("calibration.json.partial");
    let mut writer = BufWriter::new(File::create_new(&partial)?);
    serde_json::to_writer(&mut writer, &report).map_err(io::Error::from)?;
    writer.flush()?;
    fs::rename(partial, options.output.join("calibration.json"))?;
    Ok(eligible)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_a_lag_limit_when_assessing_headroom_then_only_observed_lag_within_budget_passes() {
        let limits = Limits::new(1000, 100_000);
        for (lag, expected) in [
            (Some(999), true),
            (Some(1000), true),
            (Some(1001), false),
            (None, false),
        ] {
            let target = limits.check(true, Some(1000), Some(0));

            let assessment = Assessment {
                target,
                headroom: Some(limits.check(true, lag, Some(0))),
                stall_injected: false,
            };

            assert_eq!(assessment.eligible(), expected);
        }
    }

    #[test]
    fn given_a_short_run_when_lag_passes_then_overrun_still_limits_capacity() {
        let limits = Limits::new(1_000_000, 100_999);
        for (overrun, expected) in [
            (Some(99), true),
            (Some(100), true),
            (Some(101), false),
            (None, false),
        ] {
            let checks = limits.check(true, Some(90_000), overrun);

            assert!(checks.lag_ok);
            assert_eq!(checks.capacity_ok, expected);
            assert_eq!(checks.passed(), expected);
        }
    }

    #[test]
    fn given_low_lag_when_incorrect_or_stalled_then_the_run_is_ineligible() {
        let limits = Limits::new(1000, 100_000);
        for (correct, stall_injected) in [(false, false), (true, true)] {
            let target = limits.check(correct, Some(0), Some(0));

            let assessment = Assessment {
                target,
                headroom: None,
                stall_injected,
            };

            assert!(!assessment.eligible());
        }
    }
}
