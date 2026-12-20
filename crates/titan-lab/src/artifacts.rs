use crate::run_spec::WorkloadSource;
use crate::runner::{RunError, RunStats};
use crate::timing::{DelayDistribution, OfferTimings};
use crate::verifier::ReaderReport;
use crate::{RunSpec, evaluate_run};
use serde::{Serialize, Serializer};
use std::fmt::Display;

/// Collect the planned count, progress and optional failure for serialization.
///
/// Supply the specification, execution result and timings from the same run.
/// A failed run retains its last valid counters. A successful execution can
/// still fail the checks in [`evaluate_run`].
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

/// Evaluate evidence from one run and preserve its correctness outcome.
///
/// In JSON, `failure` is null on success or contains the first failure selected
/// by [`evaluate_run`]. Keep all reader reports alongside this outcome.
pub fn evaluation_evidence<E: Display>(
    spec: &RunSpec<'_, impl WorkloadSource>,
    execution: &Result<RunStats, RunError<E>>,
    timings: &OfferTimings,
    reports: &[ReaderReport],
) -> impl Serialize {
    #[derive(Serialize)]
    struct Evaluation<F: Serialize> {
        #[serde(rename = "failure", serialize_with = "crate::serialize_outcome")]
        outcome: Result<(), F>,
    }

    Evaluation {
        outcome: evaluate_run(spec, execution, timings, reports),
    }
}

/// Preserve one delay distribution with inclusive nanosecond bounds.
///
/// Only nonempty buckets are emitted, in ascending order. The exact maximum
/// can fall below the last bucket's upper bound and is null in JSON when empty.
pub fn histogram_evidence(distribution: &DelayDistribution) -> impl Serialize {
    #[derive(Serialize)]
    struct Histogram<'a> {
        unit: &'static str,
        count: u64,
        max_ns: Option<u64>,
        #[serde(serialize_with = "serialize_buckets")]
        buckets: &'a DelayDistribution,
    }

    Histogram {
        unit: "ns",
        count: distribution.count(),
        max_ns: distribution.max_ns(),
        buckets: distribution,
    }
}

fn serialize_buckets<S: Serializer>(
    distribution: &DelayDistribution,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    #[derive(Serialize)]
    struct Bucket {
        low: u64,
        high: u64,
        count: u64,
    }

    serializer.collect_seq(distribution.buckets().map(|(range, count)| {
        let (low, high) = range.into_inner();
        Bucket { low, high, count }
    }))
}
