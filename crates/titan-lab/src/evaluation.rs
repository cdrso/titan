use crate::run_spec::WorkloadSource;
use crate::runner::{RunError, RunFailure, RunStats};
use crate::timing::OfferTimings;
use crate::verifier::{ReaderReport, VerificationError};
use crate::{RunRequirement, RunSpec};
use serde::Serialize;
use titan_node::ClientId;

/// Check execution, publication counts, timing coverage, retries and reader reports in order.
///
/// Supply evidence from the same run. A failed execution always fails evaluation,
/// even if its partial counts match the plan. All evidence remains available for
/// reporting. Success leaves performance targets and timing budgets unevaluated.
///
/// These inputs establish [local verification](RunRequirement::LocalVerification).
/// Transport runs also need evidence such as a receiver observation interval,
/// a supervisor's callback report or confirmation of a clean close.
///
/// Each configured reader must submit exactly one successful report, including
/// readers on idle routes. Unexpected readers take precedence over duplicate
/// reports, then missing reports, then verification failures. The lowest reader
/// ID breaks ties so arrival order cannot change the reported error.
pub fn evaluate_run<'a, E>(
    spec: &RunSpec<'_, impl WorkloadSource>,
    execution: &'a Result<RunStats, RunError<E>>,
    timings: &OfferTimings,
    reports: &[ReaderReport],
) -> Result<(), EvaluationError<&'a RunFailure<E>>> {
    let stats = execution
        .as_ref()
        .map_err(|error| EvaluationError::Execution(&error.cause))?;
    let requirement = spec.requirement();
    match requirement {
        RunRequirement::LocalVerification => {}
        RunRequirement::ObservedDelivery
        | RunRequirement::CallbackCompletion
        | RunRequirement::GroupConfirmation => {
            return Err(EvaluationError::MissingEvidence(requirement));
        }
    }

    let planned = spec.planned_events();
    if stats.accepted != planned || stats.completed != planned {
        return Err(EvaluationError::EventCounts {
            planned,
            accepted: stats.accepted,
            completed: stats.completed,
        });
    }

    let first_attempts = timings.first_attempt_lag.count();
    let retry_delays = timings.retry_delay.count();
    let acceptance_lags = timings.acceptance_lag.count();
    if first_attempts != planned
        || retry_delays != planned
        || acceptance_lags != planned
        || timings.retried_events > planned
    {
        return Err(EvaluationError::TimingCounts {
            planned,
            first_attempts,
            retry_delays,
            acceptance_lags,
            retried_events: timings.retried_events,
        });
    }

    // A successful run retries every unsent suffix. One event can block
    // repeatedly, and one partial offer can leave several events to retry.
    let had_partial_offers = stats.partial_offers > 0;
    let had_retries = timings.retried_events > 0;
    if had_partial_offers != had_retries {
        return Err(EvaluationError::RetryMismatch {
            partial_offers: stats.partial_offers,
            retried_events: timings.retried_events,
        });
    }

    verify_reader_reports(spec, reports)?;
    Ok(())
}

fn verify_reader_reports(
    spec: &RunSpec<'_, impl WorkloadSource>,
    reports: &[ReaderReport],
) -> Result<(), ParticipationError> {
    let unexpected = reports
        .iter()
        .map(ReaderReport::reader_id)
        .filter(|&id| !spec.readers().any(|reader| reader == id))
        .min();
    if let Some(reader) = unexpected {
        return Err(ParticipationError::UnexpectedReader(reader));
    }

    let count = |id| {
        reports
            .iter()
            .filter(|report| report.reader_id() == id)
            .count()
    };
    if let Some(reader) = spec.readers().filter(|&id| count(id) > 1).min() {
        return Err(ParticipationError::DuplicateReport(reader));
    }
    if let Some(reader) = spec.readers().filter(|&id| count(id) == 0).min() {
        return Err(ParticipationError::MissingReport(reader));
    }

    let failures = reports.iter().filter_map(|report| {
        let error = report.outcome().err()?;
        Some((report.reader_id(), error))
    });
    if let Some((reader, error)) = failures.min_by_key(|&(reader, _)| reader) {
        return Err(ParticipationError::ReaderFailed { reader, error });
    }
    Ok(())
}

/// The first failure found while evaluating a run.
#[derive(Debug, PartialEq, Eq, thiserror::Error, Serialize)]
#[serde(tag = "kind", content = "details", rename_all = "snake_case")]
pub enum EvaluationError<F> {
    /// The original failure borrowed from the execution result.
    #[error("execution failed: {0}")]
    Execution(F),
    /// Local counts and reader reports alone cannot establish this requirement.
    #[error("missing evidence for {0:?}")]
    MissingEvidence(RunRequirement),
    #[error("planned {planned} events, accepted {accepted}, completed {completed}")]
    EventCounts {
        planned: u64,
        accepted: u64,
        completed: u64,
    },
    #[error(
        "planned {planned} events, recorded {first_attempts} first-attempt lags, \
             {retry_delays} retry delays, {acceptance_lags} acceptance lags and \
             {retried_events} retried events"
    )]
    TimingCounts {
        planned: u64,
        first_attempts: u64,
        retry_delays: u64,
        acceptance_lags: u64,
        retried_events: u64,
    },
    #[error(
        "execution recorded {partial_offers} partial offers but timings recorded {retried_events} retried events"
    )]
    RetryMismatch {
        partial_offers: u64,
        retried_events: u64,
    },
    /// Participation failures already carry their own failure kind.
    #[error(transparent)]
    #[serde(untagged)]
    Participation(#[from] ParticipationError),
}

/// Why the collected reader reports fail the run's participation requirements.
#[derive(Debug, PartialEq, Eq, thiserror::Error, Serialize)]
#[serde(tag = "kind", content = "details", rename_all = "snake_case")]
pub enum ParticipationError {
    #[error("received a report from unexpected reader {0}")]
    UnexpectedReader(ClientId),
    #[error("received multiple reports from reader {0}")]
    DuplicateReport(ClientId),
    #[error("missing report from reader {0}")]
    MissingReport(ClientId),
    #[error("reader {reader} failed verification: {error}")]
    ReaderFailed {
        reader: ClientId,
        #[source]
        error: VerificationError,
    },
}
