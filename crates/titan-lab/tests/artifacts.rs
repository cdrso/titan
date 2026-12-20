mod common;

use common::{message, schedule, topology};
use serde_json::json;
use std::{io, num::NonZeroU32};
use titan_lab::runner::{OfferFailure, RunError, RunFailure, RunStats};
use titan_lab::timing::OfferTimings;
use titan_lab::{PayloadMode, Replay, RunSpec, TraceEntry, execution_evidence};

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
