use crate::RunSpec;
use crate::run_spec::WorkloadSource;
use crate::runner::{RunError, RunStats};
use crate::timing::OfferTimings;
use serde::Serialize;
use std::fmt::Display;

/// Collect the planned count, progress and optional failure for serialization.
///
/// Supply the specification, execution result and timings from the same run.
/// A failed run retains its last valid counters. A successful execution can
/// still fail the checks in [`evaluate_run`](crate::evaluate_run).
pub fn execution_evidence<E: Display>(
    spec: &RunSpec<'_, impl WorkloadSource>,
    execution: &Result<RunStats, RunError<E>>,
    timings: &OfferTimings,
) -> impl Serialize {
    #[derive(Serialize)]
    struct Execution<'a, F> {
        planned_events: u64,
        #[serde(flatten)]
        stats: &'a RunStats,
        retried_events: u64,
        failure: Option<&'a F>,
    }

    let (stats, failure) = match execution {
        Ok(stats) => (stats, None),
        Err(error) => (&error.stats, Some(&error.cause)),
    };
    Execution {
        planned_events: spec.planned_events(),
        stats,
        retried_events: timings.retried_events,
        failure,
    }
}
