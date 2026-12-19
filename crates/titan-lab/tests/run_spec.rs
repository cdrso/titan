mod common;

use common::{id, message, schedule, topology, topology_with_price_readers};
use std::num::NonZeroU32;
use titan_lab::verifier::VerificationError;
use titan_lab::{ParticipationError, PayloadMode, Replay, RunSpec, TraceEntry, WorkloadError};

#[test]
fn given_an_unknown_pattern_route_when_creating_a_run_spec_then_it_fails_even_if_never_emitted() {
    let topology = topology();
    let pattern = [message(7, 8), message(99, 8)];
    for count in [1, 2] {
        let source = schedule(&pattern, count);

        let result = RunSpec::new(&topology, source, PayloadMode::IdOnly);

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

    let result = RunSpec::new(&topology, source, PayloadMode::IdOnly);

    assert_eq!(result.err(), Some(WorkloadError::UnknownRoute(id(99))));
}

#[test]
fn given_an_idle_route_when_listing_required_readers_then_its_readers_still_participate() {
    let topology = topology();
    let pattern = [message(8, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), PayloadMode::IdOnly).unwrap();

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
    let mode = PayloadMode::Seeded { seed: 42 };
    let spec = RunSpec::new(&topology, replay, mode).unwrap();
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
    assert_eq!(spec.verify_reader_reports(&reports), Ok(()));
}

#[test]
fn given_a_seeded_replay_when_the_seed_differs_then_the_reader_rejects_the_body() {
    let topology = topology();
    let trace = [TraceEntry {
        scheduled_ns: 5,
        message: message(7, 17),
    }];
    let replay = Replay::new(&trace, 6, NonZeroU32::MIN).unwrap();
    let spec = RunSpec::new(&topology, replay, PayloadMode::Seeded { seed: 123 }).unwrap();
    let mut reader = spec.verifier(id(201)).unwrap();
    let event = spec.workload().into_iter().next().unwrap();
    let mut buffer = [0; 17];

    let payload = PayloadMode::Seeded { seed: 42 }
        .write_payload(event, &mut buffer)
        .unwrap();
    let result = reader.verify(event.message.route_id, payload);

    assert_eq!(result, Err(VerificationError::CorruptBody(event.id)));
    assert_eq!(reader.finish().outcome(), result);
}

#[test]
fn given_idle_readers_when_checking_reports_then_each_must_still_report() {
    let topology = topology();
    let pattern = [message(8, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), PayloadMode::IdOnly).unwrap();
    let mut trades = spec.verifier(id(203)).unwrap();
    trades.verify(id(8), &0_u64.to_le_bytes()).unwrap();
    let reports = [
        trades.finish(),
        spec.verifier(id(201)).unwrap().finish(),
        spec.verifier(id(202)).unwrap().finish(),
    ];

    let empty = spec.verify_reader_reports(&[]);
    let missing = spec.verify_reader_reports(&reports[..2]);
    let complete = spec.verify_reader_reports(&reports);

    assert_eq!(empty, Err(ParticipationError::MissingReport(id(201))));
    assert_eq!(missing, Err(ParticipationError::MissingReport(id(202))));
    assert_eq!(complete, Ok(()));
}

#[test]
fn given_a_duplicate_replacing_a_reader_when_counts_match_then_the_duplicate_is_reported() {
    let topology = topology();
    let replay = Replay::new(&[], 1, NonZeroU32::MIN).unwrap();
    let spec = RunSpec::new(&topology, replay, PayloadMode::IdOnly).unwrap();
    let reports = [202, 201, 202].map(|reader| spec.verifier(id(reader)).unwrap().finish());

    let result = spec.verify_reader_reports(&reports);

    assert_eq!(result, Err(ParticipationError::DuplicateReport(id(202))));
}

#[test]
fn given_unexpected_readers_when_report_order_changes_then_the_same_reader_is_reported() {
    let topology = topology();
    let other = topology_with_price_readers(vec![id(204), id(205)]);
    let pattern = [message(8, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), PayloadMode::IdOnly).unwrap();
    let foreign = RunSpec::new(&other, schedule(&pattern, 1), PayloadMode::IdOnly).unwrap();
    let mut reports = [205, 204, 205].map(|reader| foreign.verifier(id(reader)).unwrap().finish());

    let first = spec.verify_reader_reports(&reports);
    reports.rotate_left(1);
    let second = spec.verify_reader_reports(&reports);

    assert_eq!(first, Err(ParticipationError::UnexpectedReader(id(204))));
    assert_eq!(second, first);
}

#[test]
fn given_failed_readers_when_checking_reports_then_membership_errors_take_precedence() {
    let topology = topology();
    let pattern = [message(7, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), PayloadMode::IdOnly).unwrap();
    let mut prices = spec.verifier(id(201)).unwrap();
    let error = prices.verify(id(7), &1_u64.to_le_bytes()).unwrap_err();
    let mut reports = [
        spec.verifier(id(202)).unwrap().finish(),
        prices.finish(),
        spec.verifier(id(203)).unwrap().finish(),
    ];

    let missing = spec.verify_reader_reports(&reports[..2]);
    let complete = spec.verify_reader_reports(&reports);
    reports.reverse();
    let reversed = spec.verify_reader_reports(&reports);

    assert_eq!(missing, Err(ParticipationError::MissingReport(id(203))));
    assert_eq!(
        complete,
        Err(ParticipationError::ReaderFailed {
            reader: id(201),
            error,
        })
    );
    assert_eq!(reversed, complete);
}
