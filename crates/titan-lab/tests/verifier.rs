mod common;

use common::{id, message, schedule, topology};
use std::num::NonZeroU32;
use titan_lab::PayloadMode::{IdOnly, Seeded};
use titan_lab::RunRequirement::LocalVerification;
use titan_lab::verifier::VerificationError;
use titan_lab::{PayloadMode, Replay, RunSpec, TraceEntry};
use titan_protocol::MAX_PAYLOAD_BYTES;

const MODES: [PayloadMode; 2] = [IdOnly, Seeded { seed: 42 }];

#[test]
fn given_a_publisher_or_unknown_client_when_creating_a_verifier_then_it_is_rejected() {
    let pattern = [message(7, 8)];
    let topology = topology();
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), IdOnly, LocalVerification).unwrap();
    for reader in [id(101), id(999)] {
        let result = spec.verifier(reader);

        assert_eq!(result.err(), Some(VerificationError::UnknownReader(reader)));
    }
}

#[test]
fn given_interleaved_routes_when_readers_verify_then_each_expects_its_own_global_ids() {
    let topology = topology();
    let pattern = [message(7, 8), message(8, 8), message(7, 8)];
    for mode in MODES {
        let spec = RunSpec::new(&topology, schedule(&pattern, 5), mode, LocalVerification).unwrap();
        let mut a = spec.verifier(id(201)).unwrap();
        let mut b = spec.verifier(id(202)).unwrap();
        let mut c = spec.verifier(id(203)).unwrap();

        for event in [0_u64, 2, 3] {
            a.verify(id(7), &event.to_le_bytes()).unwrap();
        }
        for event in [1_u64, 4] {
            c.verify(id(8), &event.to_le_bytes()).unwrap();
        }
        b.verify(id(7), &0_u64.to_le_bytes()).unwrap();

        let complete = a.finish();
        let incomplete = b.finish();
        let trades = c.finish();

        assert_eq!(complete.reader_id(), id(201));
        assert_eq!(complete.outcome(), Ok(()));
        assert_eq!(incomplete.reader_id(), id(202));
        assert_eq!(
            incomplete.outcome(),
            Err(VerificationError::MissingEvent(2))
        );
        assert_eq!(trades.reader_id(), id(203));
        assert_eq!(trades.outcome(), Ok(()));
    }
}

#[test]
fn given_no_deliveries_when_finishing_then_only_a_reader_with_no_planned_events_passes() {
    let pattern = [message(8, 8)];
    let topology = topology();
    for mode in MODES {
        let spec = RunSpec::new(&topology, schedule(&pattern, 1), mode, LocalVerification).unwrap();
        let prices = spec.verifier(id(201)).unwrap();
        let trades = spec.verifier(id(203)).unwrap();

        let idle = prices.finish();
        let missing = trades.finish();

        assert_eq!(idle.reader_id(), id(201));
        assert_eq!(idle.outcome(), Ok(()));
        assert_eq!(missing.reader_id(), id(203));
        assert_eq!(missing.outcome(), Err(VerificationError::MissingEvent(0)));
    }
}

#[test]
fn given_a_duplicate_when_the_correct_event_follows_then_the_first_error_survives() {
    let pattern = [message(7, 8)];
    let topology = topology();
    for mode in MODES {
        let spec = RunSpec::new(&topology, schedule(&pattern, 3), mode, LocalVerification).unwrap();
        let mut reader = spec.verifier(id(201)).unwrap();
        reader.verify(id(7), &0_u64.to_le_bytes()).unwrap();
        reader.verify(id(7), &1_u64.to_le_bytes()).unwrap();

        let duplicate = reader.verify(id(7), &1_u64.to_le_bytes());
        let next = reader.verify(id(7), &2_u64.to_le_bytes());
        let report = reader.finish();

        let failure = Err(VerificationError::WrongId {
            expected: 2,
            actual: 1,
        });
        assert_eq!(duplicate, failure);
        assert_eq!(next, failure);
        assert_eq!(report.reader_id(), id(201));
        assert_eq!(report.outcome(), failure);
    }
}

#[test]
fn given_tied_events_when_the_second_arrives_first_then_order_is_rejected() {
    let trace = [TraceEntry {
        scheduled_ns: 5,
        message: message(7, 8),
    }; 2];
    let topology = topology();
    for mode in MODES {
        let replay = Replay::new(&trace, 6, NonZeroU32::new(2).unwrap()).unwrap();
        let spec = RunSpec::new(&topology, replay, mode, LocalVerification).unwrap();
        let mut reader = spec.verifier(id(201)).unwrap();

        let result = reader.verify(id(7), &1_u64.to_le_bytes());

        assert_eq!(
            result,
            Err(VerificationError::WrongId {
                expected: 0,
                actual: 1
            })
        );
    }
}

#[test]
fn given_a_correct_id_on_the_wrong_route_when_verifying_then_the_route_is_rejected() {
    let pattern = [message(7, 8)];
    let topology = topology();
    for mode in MODES {
        let spec = RunSpec::new(&topology, schedule(&pattern, 1), mode, LocalVerification).unwrap();
        let mut reader = spec.verifier(id(201)).unwrap();

        let result = reader.verify(id(8), &0_u64.to_le_bytes());

        assert_eq!(
            result,
            Err(VerificationError::WrongRoute {
                expected: id(7),
                actual: id(8)
            })
        );
    }
}

#[test]
fn given_an_incorrect_length_when_verifying_then_even_a_truncated_id_fails_safely() {
    let pattern = [message(7, 12)];
    let topology = topology();
    for mode in MODES {
        let spec = RunSpec::new(&topology, schedule(&pattern, 1), mode, LocalVerification).unwrap();
        for actual in [0, 7, 8, 11, 13] {
            let mut reader = spec.verifier(id(201)).unwrap();

            let result = reader.verify(id(7), &[0; 13][..actual]);

            assert_eq!(
                result,
                Err(VerificationError::WrongLength {
                    event: 0,
                    expected: 12,
                    actual
                })
            );
        }
    }
}

#[test]
fn given_a_stale_body_with_the_correct_id_when_verifying_then_only_seeded_mode_rejects_it() {
    let pattern = [message(7, 17)];
    let topology = topology();
    let seeded = Seeded { seed: 42 };
    let mut payload = [0; 17];
    for mode in MODES {
        let spec = RunSpec::new(&topology, schedule(&pattern, 2), mode, LocalVerification).unwrap();
        let mut reader = spec.verifier(id(201)).unwrap();
        let mut events = spec.workload().into_iter();
        let first = events.next().unwrap();
        let second = events.next().unwrap();
        seeded.write_payload(first, &mut payload).unwrap();
        reader.verify(id(7), &payload).unwrap();

        IdOnly.write_payload(second, &mut payload).unwrap();
        let result = reader.verify(id(7), &payload);

        let expected = match mode {
            IdOnly => Ok(()),
            Seeded { .. } => Err(VerificationError::CorruptBody(1)),
        };
        assert_eq!(result, expected);
        assert_eq!(reader.finish().outcome(), expected);
    }
}

#[test]
fn given_variable_lengths_when_verifying_seeded_events_then_each_uses_its_own_id_and_size() {
    let pattern = [message(7, 8), message(7, MAX_PAYLOAD_BYTES), message(7, 17)];
    let topology = topology();
    let mode = Seeded { seed: 123 };
    let spec = RunSpec::new(&topology, schedule(&pattern, 3), mode, LocalVerification).unwrap();
    let mut reader = spec.verifier(id(201)).unwrap();
    let mut buffer = [0; MAX_PAYLOAD_BYTES];

    for event in spec.workload() {
        let payload = spec
            .payload_mode()
            .write_payload(event, &mut buffer)
            .unwrap();
        reader.verify(id(7), payload).unwrap();
    }

    assert_eq!(reader.finish().outcome(), Ok(()));
}

#[test]
fn given_a_seeded_partial_word_when_its_last_byte_changes_then_verification_fails() {
    let pattern = [message(7, 17)];
    let topology = topology();
    let mode = Seeded { seed: 42 };
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), mode, LocalVerification).unwrap();
    let mut reader = spec.verifier(id(201)).unwrap();
    let event = spec.workload().into_iter().next().unwrap();
    let mut payload = [0; 17];
    mode.write_payload(event, &mut payload).unwrap();

    payload[16] ^= 1;
    let result = reader.verify(id(7), &payload);

    assert_eq!(result, Err(VerificationError::CorruptBody(0)));
}

#[test]
fn given_a_complete_sequence_when_an_extra_event_arrives_then_the_verdict_fails() {
    let pattern = [message(7, 8)];
    let topology = topology();
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), IdOnly, LocalVerification).unwrap();
    let mut reader = spec.verifier(id(201)).unwrap();
    reader.verify(id(7), &0_u64.to_le_bytes()).unwrap();

    let result = reader.verify(id(7), &0_u64.to_le_bytes());

    assert_eq!(result, Err(VerificationError::UnexpectedDelivery));
    assert_eq!(reader.finish().outcome(), result);
}
