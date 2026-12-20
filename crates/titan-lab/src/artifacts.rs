use crate::run_spec::WorkloadSource;
use crate::runner::{RunError, RunStats};
use crate::timing::{DelayDistribution, OfferTimings};
use crate::verifier::ReaderReport;
use crate::{RunSpec, evaluate_run};
use serde::{Serialize, Serializer};
use std::fmt::Display;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::Path;

const RESULTS_FORMAT_VERSION: u32 = 1;

/// Write one run after measurement ends, including runs that failed evaluation.
///
/// The parent directory must exist. Creating the run directory reserves it
/// for this writer. An existing run, even an incomplete one, is never reused.
///
/// Readers should wait for `results.json` before using the three files in
/// `histograms/`. An error leaves partial evidence in place. Publication
/// does not guarantee durability across power loss.
pub fn write_run<E: Display>(
    directory: &Path,
    spec: &RunSpec<'_, impl WorkloadSource + Serialize>,
    execution: &Result<RunStats, RunError<E>>,
    timings: &OfferTimings,
    reports: &[ReaderReport],
) -> io::Result<()> {
    fs::create_dir(directory)?;
    let partial = directory.join("results.json.partial");
    write_json(&partial, run_evidence(spec, execution, timings, reports))?;

    let histograms = directory.join("histograms");
    fs::create_dir(&histograms)?;
    for (name, distribution) in [
        ("first_attempt_lag.json", &timings.first_attempt_lag),
        ("retry_delay.json", &timings.retry_delay),
        ("acceptance_lag.json", &timings.acceptance_lag),
    ] {
        write_json(&histograms.join(name), histogram_evidence(distribution))?;
    }

    fs::rename(partial, directory.join("results.json"))
}

fn write_json(path: &Path, evidence: impl Serialize) -> io::Result<()> {
    let mut writer = BufWriter::new(File::create_new(path)?);
    serde_json::to_writer(&mut writer, &evidence)?;
    writer.flush()
}

/// Assemble `results.json` from the inputs and observations of one run.
///
/// The topology in `spec` identifies all required readers. Preserve submitted
/// reports in their original order, including duplicates. The evaluation uses
/// the same evidence even when execution failed. Serialize each timing
/// distribution separately with [`histogram_evidence`].
pub fn run_evidence<E: Display>(
    spec: &RunSpec<'_, impl WorkloadSource + Serialize>,
    execution: &Result<RunStats, RunError<E>>,
    timings: &OfferTimings,
    reports: &[ReaderReport],
) -> impl Serialize {
    #[derive(Serialize)]
    struct Results<'a, Spec, Execution, Evaluation> {
        format_version: u32,
        spec: Spec,
        execution: Execution,
        reader_reports: &'a [ReaderReport],
        evaluation: Evaluation,
    }

    Results {
        format_version: RESULTS_FORMAT_VERSION,
        spec,
        execution: execution_evidence(spec, execution, timings),
        reader_reports: reports,
        evaluation: evaluation_evidence(spec, execution, timings, reports),
    }
}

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
