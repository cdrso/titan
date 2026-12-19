use std::{net::SocketAddrV4, num::NonZeroU32};
use titan_lab::verifier::{ReaderVerifier, VerificationError};
use titan_lab::{EventRate, MessageSpec, PayloadLen, PayloadMode, Replay, Schedule, TraceEntry};
use titan_node::{
    Endpoint, NodeDescriptor, RateMbps, RouteDescriptor, Topic, Topology, WindowSize,
};
use titan_protocol::MAX_PAYLOAD_BYTES;

const MODES: [PayloadMode; 2] = [PayloadMode::IdOnly, PayloadMode::Seeded { seed: 42 }];

fn id(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).unwrap()
}

fn topology() -> Topology {
    let nodes = [1, 2].map(|n| NodeDescriptor {
        id: id(n.into()),
        addr: Endpoint::try_from(SocketAddrV4::new([192, 0, 2, n].into(), 9100)).unwrap(),
        egress_mbps: RateMbps::try_from(500).unwrap(),
    });
    let prices = RouteDescriptor {
        id: id(7),
        topic: Topic::try_from("market.prices".to_owned()).unwrap(),
        schema: id(41),
        revision: id(1),
        source: id(1),
        destination: id(2),
        publisher: id(101),
        readers: vec![id(201), id(202)],
        window: WindowSize::try_from(1024).unwrap(),
        rate_mbps: RateMbps::try_from(400).unwrap(),
    };
    let trades = RouteDescriptor {
        id: id(8),
        topic: Topic::try_from("market.trades".to_owned()).unwrap(),
        schema: id(42),
        publisher: id(102),
        readers: vec![id(203)],
        rate_mbps: RateMbps::try_from(50).unwrap(),
        ..prices
    };
    Topology::new(nodes.into(), vec![prices, trades]).unwrap()
}

fn message(route: u32, bytes: usize) -> MessageSpec {
    MessageSpec {
        route_id: id(route),
        payload_len: PayloadLen::try_from(bytes).unwrap(),
    }
}

fn schedule(pattern: &[MessageSpec], count: u32) -> Schedule<'_> {
    Schedule::new(
        pattern,
        1_000_000_000,
        EventRate::try_from(count).unwrap(),
        NonZeroU32::MIN,
    )
    .unwrap()
}

#[test]
fn given_a_publisher_or_unknown_client_when_creating_a_verifier_then_it_is_rejected() {
    let pattern = [message(7, 8)];
    let schedule = schedule(&pattern, 1);
    for reader in [id(101), id(999)] {
        let result = ReaderVerifier::new(
            schedule.workload(),
            &topology(),
            reader,
            PayloadMode::IdOnly,
        );

        assert_eq!(result.err(), Some(VerificationError::UnknownReader(reader)));
    }
}

#[test]
fn given_interleaved_routes_when_readers_verify_then_each_expects_its_own_global_ids() {
    let topology = topology();
    let pattern = [message(7, 8), message(8, 8), message(7, 8)];
    let schedule = schedule(&pattern, 5);
    for mode in MODES {
        let reader =
            |client| ReaderVerifier::new(schedule.workload(), &topology, id(client), mode).unwrap();
        let mut a = reader(201);
        let mut b = reader(202);
        let mut c = reader(203);

        for event in [0_u64, 2, 3] {
            a.verify(id(7), &event.to_le_bytes()).unwrap();
        }
        for event in [1_u64, 4] {
            c.verify(id(8), &event.to_le_bytes()).unwrap();
        }
        b.verify(id(7), &0_u64.to_le_bytes()).unwrap();

        assert_eq!(a.finish(), Ok(()));
        assert_eq!(c.finish(), Ok(()));
        assert_eq!(b.finish(), Err(VerificationError::MissingEvent(2)));
    }
}

#[test]
fn given_no_deliveries_when_finishing_then_only_a_reader_with_no_planned_events_passes() {
    let pattern = [message(8, 8)];
    let schedule = schedule(&pattern, 1);
    let topology = topology();
    for mode in MODES {
        let prices = ReaderVerifier::new(schedule.workload(), &topology, id(201), mode).unwrap();
        let trades = ReaderVerifier::new(schedule.workload(), &topology, id(203), mode).unwrap();

        let idle = prices.finish();
        let missing = trades.finish();

        assert_eq!(idle, Ok(()));
        assert_eq!(missing, Err(VerificationError::MissingEvent(0)));
    }
}

#[test]
fn given_a_duplicate_when_the_correct_event_follows_then_the_first_error_survives() {
    let pattern = [message(7, 8)];
    let schedule = schedule(&pattern, 3);
    for mode in MODES {
        let mut reader =
            ReaderVerifier::new(schedule.workload(), &topology(), id(201), mode).unwrap();
        reader.verify(id(7), &0_u64.to_le_bytes()).unwrap();
        reader.verify(id(7), &1_u64.to_le_bytes()).unwrap();

        let duplicate = reader.verify(id(7), &1_u64.to_le_bytes());
        let next = reader.verify(id(7), &2_u64.to_le_bytes());
        let verdict = reader.finish();

        let failure = Err(VerificationError::WrongId {
            expected: 2,
            actual: 1,
        });
        assert_eq!(duplicate, failure);
        assert_eq!(next, failure);
        assert_eq!(verdict, failure);
    }
}

#[test]
fn given_tied_events_when_the_second_arrives_first_then_order_is_rejected() {
    let trace = [TraceEntry {
        scheduled_ns: 5,
        message: message(7, 8),
    }; 2];
    let replay = Replay::new(&trace, 6, NonZeroU32::new(2).unwrap()).unwrap();
    for mode in MODES {
        let mut reader =
            ReaderVerifier::new(replay.workload(), &topology(), id(201), mode).unwrap();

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
    let schedule = schedule(&pattern, 1);
    for mode in MODES {
        let mut reader =
            ReaderVerifier::new(schedule.workload(), &topology(), id(201), mode).unwrap();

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
    let schedule = schedule(&pattern, 1);
    for mode in MODES {
        for actual in [0, 7, 8, 11, 13] {
            let mut reader =
                ReaderVerifier::new(schedule.workload(), &topology(), id(201), mode).unwrap();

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
    let schedule = schedule(&pattern, 2);
    let seeded = PayloadMode::Seeded { seed: 42 };
    let mut payload = [0; 17];
    let mut events = schedule.workload().into_iter();
    let first = events.next().unwrap();
    let second = events.next().unwrap();
    for mode in MODES {
        let mut reader =
            ReaderVerifier::new(schedule.workload(), &topology(), id(201), mode).unwrap();
        seeded.write_payload(first, &mut payload).unwrap();
        reader.verify(id(7), &payload).unwrap();

        PayloadMode::IdOnly
            .write_payload(second, &mut payload)
            .unwrap();
        let result = reader.verify(id(7), &payload);

        let expected = match mode {
            PayloadMode::IdOnly => Ok(()),
            PayloadMode::Seeded { .. } => Err(VerificationError::CorruptBody(1)),
        };
        assert_eq!(result, expected);
        assert_eq!(reader.finish(), expected);
    }
}

#[test]
fn given_variable_lengths_when_verifying_seeded_events_then_each_uses_its_own_id_and_size() {
    let pattern = [message(7, 8), message(7, MAX_PAYLOAD_BYTES), message(7, 17)];
    let schedule = schedule(&pattern, 3);
    let mode = PayloadMode::Seeded { seed: 123 };
    let mut reader = ReaderVerifier::new(schedule.workload(), &topology(), id(201), mode).unwrap();
    let mut buffer = [0; MAX_PAYLOAD_BYTES];

    for event in schedule.workload() {
        let payload = mode.write_payload(event, &mut buffer).unwrap();
        reader.verify(id(7), payload).unwrap();
    }

    assert_eq!(reader.finish(), Ok(()));
}

#[test]
fn given_a_seeded_partial_word_when_its_last_byte_changes_then_verification_fails() {
    let pattern = [message(7, 17)];
    let schedule = schedule(&pattern, 1);
    let mode = PayloadMode::Seeded { seed: 42 };
    let mut reader = ReaderVerifier::new(schedule.workload(), &topology(), id(201), mode).unwrap();
    let event = schedule.workload().into_iter().next().unwrap();
    let mut payload = [0; 17];
    mode.write_payload(event, &mut payload).unwrap();

    payload[16] ^= 1;
    let result = reader.verify(id(7), &payload);

    assert_eq!(result, Err(VerificationError::CorruptBody(0)));
}

#[test]
fn given_a_complete_sequence_when_an_extra_event_arrives_then_the_verdict_fails() {
    let pattern = [message(7, 8)];
    let schedule = schedule(&pattern, 1);
    let mut reader = ReaderVerifier::new(
        schedule.workload(),
        &topology(),
        id(201),
        PayloadMode::IdOnly,
    )
    .unwrap();
    reader.verify(id(7), &0_u64.to_le_bytes()).unwrap();

    let result = reader.verify(id(7), &0_u64.to_le_bytes());

    assert_eq!(result, Err(VerificationError::UnexpectedDelivery));
    assert_eq!(reader.finish(), result);
}
