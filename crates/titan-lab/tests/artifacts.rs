mod common;

use common::{id, message, schedule, topology};
use serde_json::json;
use std::{io, num::NonZeroU32};
use titan_lab::runner::{OfferFailure, RunError, RunFailure, RunStats};
use titan_lab::timing::OfferTimings;
use titan_lab::verifier::VerificationError;
use titan_lab::{
    PayloadMode, Replay, RunSpec, TraceEntry, evaluation_evidence, execution_evidence,
};

#[test]
fn given_a_successful_execution_when_serializing_then_retries_and_progress_are_preserved() {
    let topology = topology();
    let pattern = [message(7, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 3), PayloadMode::IdOnly).unwrap();
    let execution: Result<_, RunError<io::Error>> = Ok(RunStats {
        accepted: 3,
        completed: 3,
        partial_offers: 2,
        overrun_ns: 15,
    });
    let timings = OfferTimings {
        retried_events: 1,
        ..OfferTimings::default()
    };

    let evidence = serde_json::to_value(execution_evidence(&spec, &execution, &timings)).unwrap();

    assert_eq!(
        evidence,
        json!({
            "planned_events": 3,
            "accepted": 3,
            "completed": 3,
            "partial_offers": 2,
            "overrun_ns": 15,
            "retried_events": 1,
            "failure": null
        })
    );
}

#[test]
fn given_a_failed_offer_when_serializing_then_the_last_offer_and_run_totals_are_distinct() {
    let topology = topology();
    let trace = [TraceEntry {
        scheduled_ns: 0,
        message: message(8, 16),
    }; 5];
    let replay = Replay::new(&trace, 100, NonZeroU32::new(5).unwrap()).unwrap();
    let spec = RunSpec::new(&topology, replay, PayloadMode::IdOnly).unwrap();
    // Two events completed before the retry accepted one more and failed.
    let execution = Err(RunError {
        cause: RunFailure::Offer(OfferFailure {
            accepted: 1,
            error: io::Error::other("connection lost"),
        }),
        stats: RunStats {
            accepted: 3,
            completed: 2,
            partial_offers: 2,
            overrun_ns: 0,
        },
    });
    let timings = OfferTimings {
        retried_events: 1,
        ..OfferTimings::default()
    };

    let evidence = serde_json::to_value(execution_evidence(&spec, &execution, &timings)).unwrap();

    assert_eq!(
        evidence,
        json!({
            "planned_events": 5,
            "accepted": 3,
            "completed": 2,
            "partial_offers": 2,
            "overrun_ns": 0,
            "retried_events": 1,
            "failure": {
                "kind": "offer",
                "details": { "accepted": 1, "error": "connection lost" }
            }
        })
    );
}

#[test]
fn given_runner_failures_when_serializing_then_each_kind_retains_its_details() {
    let cases = [
        (
            RunFailure::ClockWentBackwards,
            json!({"kind": "clock_went_backwards"}),
        ),
        (
            RunFailure::BurstAllocation(32),
            json!({"kind": "burst_allocation", "details": 32}),
        ),
        (
            RunFailure::InvalidAcceptance {
                offered: 2,
                accepted: 3,
            },
            json!({"kind": "invalid_acceptance", "details": {"offered": 2, "accepted": 3}}),
        ),
        (
            RunFailure::InvalidCompletion { reported: 4 },
            json!({"kind": "invalid_completion", "details": {"reported": 4}}),
        ),
        (
            RunFailure::Poll(io::Error::other("disconnected")),
            json!({"kind": "poll", "details": "disconnected"}),
        ),
        (RunFailure::SendDeadline, json!({"kind": "send_deadline"})),
        (
            RunFailure::CompletionMismatch,
            json!({"kind": "completion_mismatch"}),
        ),
    ];
    for (failure, expected) in cases {
        let actual = serde_json::to_value(failure).unwrap();

        assert_eq!(actual, expected);
    }
}

#[test]
fn given_duplicate_reader_reports_when_serializing_then_order_and_both_outcomes_are_preserved() {
    let topology = topology();
    let pattern = [message(7, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), PayloadMode::IdOnly).unwrap();
    let missing = spec.verifier(id(202)).unwrap().finish();
    let [first, second] = [201, 202].map(|reader| {
        let mut verifier = spec.verifier(id(reader)).unwrap();
        verifier.verify(id(7), &0_u64.to_le_bytes()).unwrap();
        verifier.finish()
    });
    let reports = [missing, first, second];

    let evidence = serde_json::to_value(&reports).unwrap();

    assert_eq!(
        evidence,
        json!([
            { "reader_id": 202, "failure": { "kind": "missing_event", "details": 0 } },
            { "reader_id": 201, "failure": null },
            { "reader_id": 202, "failure": null }
        ])
    );
}

#[test]
fn given_verification_errors_when_serializing_then_each_kind_retains_its_details() {
    let cases = [
        (
            VerificationError::UnknownReader(id(999)),
            json!({"kind": "unknown_reader", "details": 999}),
        ),
        (
            VerificationError::UnexpectedDelivery,
            json!({"kind": "unexpected_delivery"}),
        ),
        (
            VerificationError::WrongRoute {
                expected: id(7),
                actual: id(8),
            },
            json!({"kind": "wrong_route", "details": {"expected": 7, "actual": 8}}),
        ),
        (
            VerificationError::WrongLength {
                event: 42,
                expected: 32,
                actual: 16,
            },
            json!({"kind": "wrong_length", "details": {"event": 42, "expected": 32, "actual": 16}}),
        ),
        (
            VerificationError::WrongId {
                expected: 42,
                actual: 43,
            },
            json!({"kind": "wrong_id", "details": {"expected": 42, "actual": 43}}),
        ),
        (
            VerificationError::CorruptBody(42),
            json!({"kind": "corrupt_body", "details": 42}),
        ),
        (
            VerificationError::MissingEvent(42),
            json!({"kind": "missing_event", "details": 42}),
        ),
    ];
    for (error, expected) in cases {
        let actual = serde_json::to_value(error).unwrap();

        assert_eq!(actual, expected);
    }
}

#[test]
fn given_matching_counts_when_serializing_evaluation_then_execution_failure_still_matters() {
    let topology = topology();
    let replay = Replay::new(&[], 1, NonZeroU32::MIN).unwrap();
    let spec = RunSpec::new(&topology, replay, PayloadMode::IdOnly).unwrap();
    let reports = [201, 202, 203].map(|reader| spec.verifier(id(reader)).unwrap().finish());
    let timings = OfferTimings::default();
    let evaluate = |execution: Result<RunStats, RunError<io::Error>>| {
        serde_json::to_value(evaluation_evidence(&spec, &execution, &timings, &reports)).unwrap()
    };

    let success = evaluate(Ok(RunStats::default()));
    let failed = evaluate(Err(RunError {
        cause: RunFailure::ClockWentBackwards,
        stats: RunStats::default(),
    }));

    assert_eq!(success, json!({ "failure": null }));
    assert_eq!(
        failed,
        json!({
            "failure": {
                "kind": "execution",
                "details": { "kind": "clock_went_backwards" }
            }
        })
    );
}

#[test]
fn given_a_failed_reader_when_serializing_evaluation_then_missing_reports_take_precedence() {
    let topology = topology();
    let replay = Replay::new(&[], 1, NonZeroU32::MIN).unwrap();
    let spec = RunSpec::new(&topology, replay, PayloadMode::IdOnly).unwrap();
    let execution: Result<_, RunError<io::Error>> = Ok(RunStats::default());
    let timings = OfferTimings::default();
    let mut reader = spec.verifier(id(201)).unwrap();
    reader.verify(id(7), &0_u64.to_le_bytes()).unwrap_err();
    let reports = [
        reader.finish(),
        spec.verifier(id(202)).unwrap().finish(),
        spec.verifier(id(203)).unwrap().finish(),
    ];

    let missing = evaluation_evidence(&spec, &execution, &timings, &reports[..2]);
    let complete = evaluation_evidence(&spec, &execution, &timings, &reports);

    assert_eq!(
        serde_json::to_value(missing).unwrap(),
        json!({ "failure": { "kind": "missing_report", "details": 203 } })
    );
    assert_eq!(
        serde_json::to_value(complete).unwrap(),
        json!({
            "failure": {
                "kind": "reader_failed",
                "details": {
                    "reader": 201,
                    "error": { "kind": "unexpected_delivery" }
                }
            }
        })
    );
}
