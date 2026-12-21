mod common;

use common::{id, message, schedule, topology};
use serde_json::json;
use std::num::NonZeroU32;
use titan_lab::PayloadMode::{IdOnly, Seeded};
use titan_lab::RunRequirement::{LocalVerification, ObservedDelivery};
use titan_lab::verifier::VerificationError;
use titan_lab::{Replay, RunSpec, TraceEntry, WorkloadError};

#[test]
fn given_a_seeded_schedule_when_serializing_then_the_pattern_and_seed_are_preserved() {
    let topology = topology();
    let pattern = [message(7, 32), message(8, 64)];
    let mode = Seeded { seed: u64::MAX };
    let source = schedule(&pattern, 100_000);
    let spec = RunSpec::new(&topology, source, mode, LocalVerification).unwrap();

    let config = serde_json::to_value(&spec).unwrap();

    assert_eq!(
        config,
        json!({
            "topology": topology,
            "workload": {
                "kind": "schedule",
                "pattern": [
                    { "route_id": 7, "payload_len": 32 },
                    { "route_id": 8, "payload_len": 64 }
                ],
                "duration_ns": 1_000_000_000,
                "rate": 100_000,
                "burst_size": 1
            },
            "payload_mode": { "kind": "seeded", "seed": u64::MAX },
            "requirement": "local_verification"
        })
    );
}

#[test]
fn given_tied_replay_events_when_serializing_then_trace_order_and_burst_limit_are_preserved() {
    let topology = topology();
    let trace = [message(8, 12), message(7, 17)].map(|message| TraceEntry {
        scheduled_ns: 5,
        message,
    });
    let replay = Replay::new(&trace, 10, NonZeroU32::new(2).unwrap()).unwrap();
    let spec = RunSpec::new(&topology, replay, IdOnly, ObservedDelivery).unwrap();

    let config = serde_json::to_value(&spec).unwrap();

    assert_eq!(
        config,
        json!({
            "topology": topology,
            "workload": {
                "kind": "replay",
                "trace": [
                    { "scheduled_ns": 5, "message": { "route_id": 8, "payload_len": 12 } },
                    { "scheduled_ns": 5, "message": { "route_id": 7, "payload_len": 17 } }
                ],
                "duration_ns": 10,
                "max_burst": 2
            },
            "payload_mode": { "kind": "id_only" },
            "requirement": "observed_delivery"
        })
    );
}

#[test]
fn given_an_unknown_pattern_route_when_creating_a_run_spec_then_it_fails_even_if_never_emitted() {
    let topology = topology();
    let pattern = [message(7, 8), message(99, 8)];
    for count in [1, 2] {
        let source = schedule(&pattern, count);

        let result = RunSpec::new(&topology, source, IdOnly, LocalVerification);

        assert_eq!(result.err(), Some(WorkloadError::UnknownRoute(id(99))));
    }
}

#[test]
fn given_a_trace_with_unknown_routes_when_creating_a_run_spec_then_the_first_is_reported() {
    let topology = topology();
    let trace = [7, 8, 99, 100].map(|route| TraceEntry {
        scheduled_ns: 0,
        message: message(route, 8),
    });
    let source = Replay::new(&trace, 1, NonZeroU32::MIN).unwrap();

    let result = RunSpec::new(&topology, source, IdOnly, LocalVerification);

    assert_eq!(result.err(), Some(WorkloadError::UnknownRoute(id(99))));
}

#[test]
fn given_an_idle_route_when_listing_required_readers_then_its_readers_still_participate() {
    let topology = topology();
    let pattern = [message(8, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), IdOnly, LocalVerification).unwrap();

    let mut readers: Vec<_> = spec.readers().collect();
    readers.sort_unstable();

    assert_eq!(readers, [id(201), id(202), id(203)]);
}

#[test]
fn given_a_replay_when_publishing_then_readers_check_the_same_messages_and_seed() {
    let topology = topology();
    let trace = [message(8, 12), message(7, 17)].map(|message| TraceEntry {
        scheduled_ns: 5,
        message,
    });
    let replay = Replay::new(&trace, 6, NonZeroU32::MIN).unwrap();
    let mode = Seeded { seed: 42 };
    let spec = RunSpec::new(&topology, replay, mode, LocalVerification).unwrap();
    let mut trades = spec.verifier(id(203)).unwrap();
    let mut prices = spec.verifier(id(201)).unwrap();
    let mut second_prices = spec.verifier(id(202)).unwrap();
    let mut buffer = [0; 17];

    let mut events = spec.workload().into_iter();
    let first = events.next().unwrap();
    let second = events.next().unwrap();
    let payload = mode.write_payload(first, &mut buffer).unwrap();
    trades.verify(id(8), payload).unwrap();
    let payload = mode.write_payload(second, &mut buffer).unwrap();
    prices.verify(id(7), payload).unwrap();
    second_prices.verify(id(7), payload).unwrap();
    let reports = [trades.finish(), prices.finish(), second_prices.finish()];

    assert_eq!(spec.payload_mode(), mode);
    for report in reports {
        assert_eq!(report.outcome(), Ok(()));
    }
}

#[test]
fn given_a_seeded_replay_when_the_seed_differs_then_the_reader_rejects_the_body() {
    let topology = topology();
    let trace = [TraceEntry {
        scheduled_ns: 5,
        message: message(7, 17),
    }];
    let replay = Replay::new(&trace, 6, NonZeroU32::MIN).unwrap();
    let mode = Seeded { seed: 123 };
    let spec = RunSpec::new(&topology, replay, mode, LocalVerification).unwrap();
    let mut reader = spec.verifier(id(201)).unwrap();
    let event = spec.workload().into_iter().next().unwrap();
    let mut buffer = [0; 17];

    let payload = Seeded { seed: 42 }
        .write_payload(event, &mut buffer)
        .unwrap();
    let result = reader.verify(event.message.route_id, payload);

    assert_eq!(result, Err(VerificationError::CorruptBody(event.id)));
    assert_eq!(reader.finish().outcome(), result);
}
