use std::num::NonZeroU32;
use titan_lab::{
    EventRate, MessageSpec, PayloadLen, PayloadMode, Replay, Schedule, ScheduledEvent, TraceEntry,
    WorkloadError,
};
use titan_node::RouteId;
use titan_protocol::MAX_PAYLOAD_BYTES;

fn message(route: u32, bytes: usize) -> MessageSpec {
    MessageSpec {
        route_id: RouteId::new(route).unwrap(),
        payload_len: PayloadLen::try_from(bytes).unwrap(),
    }
}

#[test]
fn given_a_payload_outside_the_size_limits_when_converting_then_it_is_rejected() {
    // An unchecked conversion to u16 would turn this into a valid 8-byte payload.
    let wraps_to_eight = usize::from(u16::MAX) + 1 + 8;
    for bytes in [0, 7, MAX_PAYLOAD_BYTES + 1, wraps_to_eight, usize::MAX] {
        let error = PayloadLen::try_from(bytes).unwrap_err();

        assert_eq!(error, WorkloadError::InvalidPayloadLen(bytes));
    }
}

#[test]
fn given_eight_bytes_when_writing_in_either_mode_then_only_the_id_is_sent() {
    let event = ScheduledEvent {
        id: 0x0102_0304_0506_0708,
        scheduled_ns: 0,
        message: message(7, 8),
    };
    for mode in [PayloadMode::IdOnly, PayloadMode::Seeded { seed: 42 }] {
        let mut buffer = [0xff; 9];

        let payload = mode.write_payload(event, &mut buffer).unwrap();

        assert_eq!(payload, [8, 7, 6, 5, 4, 3, 2, 1]);
        assert_eq!(buffer[8], 0xff);
    }
}

#[test]
fn given_id_only_when_reusing_storage_then_the_full_payload_keeps_its_body() {
    let event = ScheduledEvent {
        id: 42,
        scheduled_ns: 0,
        message: message(7, 32),
    };
    let mut buffer = [0xab; 64];

    let payload = PayloadMode::IdOnly
        .write_payload(event, &mut buffer)
        .unwrap();

    assert_eq!(payload.len(), 32);
    assert_eq!(payload[..8], event.id.to_le_bytes());
    assert_eq!(buffer[8..], [0xab; 56]);
}

#[test]
fn given_a_partial_final_word_when_writing_then_the_seeded_bytes_match_the_fixture() {
    let event = ScheduledEvent {
        id: 0x0102_0304_0506_0708,
        scheduled_ns: 0,
        message: message(7, 17),
    };
    let mut buffer = [0; 17];

    let payload = PayloadMode::Seeded { seed: 42 }
        .write_payload(event, &mut buffer)
        .unwrap();

    assert_eq!(
        payload[8..],
        [0x87, 0x61, 0x13, 0xe8, 0x1d, 0xc2, 0x0b, 0x6e, 0x65]
    );
}

#[test]
fn given_the_same_seed_when_event_ids_differ_then_the_payload_bodies_differ() {
    let mode = PayloadMode::Seeded { seed: 42 };
    let first = ScheduledEvent {
        id: 0,
        scheduled_ns: 0,
        message: message(7, 16),
    };
    let second = ScheduledEvent { id: 1, ..first };
    let mut a = [0; 16];
    let mut b = [0; 16];

    mode.write_payload(first, &mut a).unwrap();
    mode.write_payload(second, &mut b).unwrap();

    assert_ne!(a[8..], b[8..]);
}

#[test]
fn given_a_maximum_payload_when_retrying_then_every_byte_is_reproduced() {
    let event = ScheduledEvent {
        id: 7,
        scheduled_ns: 15,
        message: message(8, MAX_PAYLOAD_BYTES),
    };
    let mut first = [0; MAX_PAYLOAD_BYTES];
    let mut retry = [0xff; MAX_PAYLOAD_BYTES];
    let mut other_seed = [0; MAX_PAYLOAD_BYTES];
    let mode = PayloadMode::Seeded { seed: 42 };

    mode.write_payload(event, &mut first).unwrap();
    mode.write_payload(event, &mut retry).unwrap();
    PayloadMode::Seeded { seed: 43 }
        .write_payload(event, &mut other_seed)
        .unwrap();

    assert_eq!(first, retry);
    assert_ne!(first[8..], other_seed[8..]);
}

#[test]
fn given_short_storage_when_writing_then_no_bytes_change() {
    let event = ScheduledEvent {
        id: 1,
        scheduled_ns: 0,
        message: message(7, 9),
    };
    for mode in [PayloadMode::IdOnly, PayloadMode::Seeded { seed: 42 }] {
        let mut buffer = [0; 8];

        let error = mode.write_payload(event, &mut buffer).unwrap_err();

        assert_eq!(error, WorkloadError::BufferTooSmall);
        assert_eq!(buffer, [0; 8]);
    }
}

#[test]
fn given_an_invalid_event_rate_when_converting_then_it_is_rejected() {
    for rate in [0, 1_000_000_001, u32::MAX] {
        let error = EventRate::try_from(rate).unwrap_err();

        assert_eq!(error, WorkloadError::InvalidRate(rate));
    }
}

#[test]
fn given_an_empty_pattern_when_scheduling_then_it_is_rejected() {
    let rate = EventRate::try_from(1).unwrap();

    let result = Schedule::new(&[], 1_000_000_000, rate, NonZeroU32::MIN);

    assert!(matches!(result, Err(WorkloadError::EmptyPattern)));
}

#[test]
fn given_less_than_one_event_interval_when_scheduling_then_no_events_are_emitted() {
    let pattern = [message(7, 32)];
    let rate = EventRate::try_from(1).unwrap();

    let workload = Schedule::new(&pattern, 999_999_999, rate, NonZeroU32::MIN)
        .unwrap()
        .workload();

    assert_eq!(workload.into_iter().next(), None);
}

#[test]
fn given_a_fractional_interval_when_scheduling_then_bursts_use_the_same_truncated_step() {
    let pattern = [message(7, 24)];
    let rate = EventRate::try_from(9).unwrap();
    let burst = NonZeroU32::new(4).unwrap();

    let times: Vec<_> = Schedule::new(&pattern, 2_000_000_000, rate, burst)
        .unwrap()
        .workload()
        .into_iter()
        .map(|event| event.scheduled_ns)
        .collect();

    // Round down 4 s / 9 once, then add 444,444,444 ns for each burst.
    assert_eq!(times.len(), 18);
    assert_eq!(times[0..4], [0; 4]);
    assert_eq!(times[4..8], [444_444_444; 4]);
    assert_eq!(times[8..12], [888_888_888; 4]);
    assert_eq!(times[12..16], [1_333_333_332; 4]);
    assert_eq!(times[16..], [1_777_777_776; 2]);
}

#[test]
fn given_a_mixed_pattern_when_scheduling_then_ids_span_routes_and_fractional_events_drop() {
    let pattern = [message(7, 32), message(8, 65)];
    let rate = EventRate::try_from(100).unwrap();

    let events: Vec<_> = Schedule::new(&pattern, 35_000_000, rate, NonZeroU32::MIN)
        .unwrap()
        .workload()
        .into_iter()
        .map(|event| (event.id, event.scheduled_ns, event.message))
        .collect();

    assert_eq!(
        events,
        [
            (0, 0, pattern[0]),
            (1, 10_000_000, pattern[1]),
            (2, 20_000_000, pattern[0])
        ]
    );
}

#[test]
fn given_a_repeating_pattern_when_a_new_burst_starts_then_the_pattern_continues() {
    let pattern = [message(7, 32), message(8, 65)];
    let rate = EventRate::try_from(100).unwrap();
    let burst = NonZeroU32::new(3).unwrap();

    let events: Vec<_> = Schedule::new(&pattern, 50_000_000, rate, burst)
        .unwrap()
        .workload()
        .into_iter()
        .map(|event| (event.id, event.scheduled_ns, event.message))
        .collect();

    assert_eq!(
        events,
        [
            (0, 0, pattern[0]),
            (1, 0, pattern[1]),
            (2, 0, pattern[0]),
            (3, 30_000_000, pattern[1]),
            (4, 30_000_000, pattern[0]),
        ]
    );
}

#[test]
fn given_a_schedule_when_traversals_overlap_then_they_yield_the_same_events() {
    let pattern = [message(7, 32), message(8, 44)];
    let rate = EventRate::try_from(5).unwrap();
    let burst = NonZeroU32::new(2).unwrap();
    let schedule = Schedule::new(&pattern, 1_000_000_000, rate, burst).unwrap();
    let mut publisher = schedule.workload().into_iter();

    let first = publisher.next().unwrap();
    let reader: Vec<_> = schedule.workload().into_iter().collect();

    assert_eq!(reader.len(), 5);
    assert_eq!(reader[0], first);
    assert_eq!(publisher.collect::<Vec<_>>(), reader[1..]);
}

#[test]
fn given_maximum_inputs_when_scheduling_then_the_first_burst_is_available_without_overflow() {
    let pattern = [message(7, 8)];
    let rate = EventRate::try_from(1_000_000_000).unwrap();

    let mut events = Schedule::new(&pattern, u64::MAX, rate, NonZeroU32::MAX)
        .unwrap()
        .workload()
        .into_iter();

    assert_eq!(events.next().unwrap().scheduled_ns, 0);
    assert_eq!(events.next().unwrap().scheduled_ns, 0);
}

#[test]
fn given_tied_timestamps_when_replaying_then_file_order_and_lengths_are_preserved() {
    let trace = [
        TraceEntry {
            scheduled_ns: 0,
            message: message(7, 20),
        },
        TraceEntry {
            scheduled_ns: 5,
            message: message(8, 44),
        },
        TraceEntry {
            scheduled_ns: 5,
            message: message(7, 12),
        },
    ];

    let events: Vec<_> = Replay::new(&trace, 6, NonZeroU32::MIN)
        .unwrap()
        .workload()
        .into_iter()
        .collect();

    assert_eq!(events.len(), trace.len());
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.id, index as u64);
        assert_eq!(event.scheduled_ns, trace[index].scheduled_ns);
        assert_eq!(event.message, trace[index].message);
    }
}

#[test]
fn given_a_replay_when_traversals_overlap_then_they_preserve_the_same_tied_events() {
    let trace = [message(7, 20), message(8, 44)].map(|message| TraceEntry {
        scheduled_ns: 5,
        message,
    });
    let replay = Replay::new(&trace, 6, NonZeroU32::MIN).unwrap();
    let mut publisher = replay.workload().into_iter();

    let first = publisher.next().unwrap();
    let reader: Vec<_> = replay.workload().into_iter().collect();

    assert_eq!(reader.len(), trace.len());
    assert_eq!(reader[0], first);
    assert_eq!(publisher.collect::<Vec<_>>(), reader[1..]);
}

#[test]
fn given_decreasing_times_when_replaying_then_the_first_invalid_index_is_reported() {
    let trace = [0, 5, 5, 4, 3].map(|scheduled_ns| TraceEntry {
        scheduled_ns,
        message: message(7, 20),
    });

    let result = Replay::new(&trace, 6, NonZeroU32::MIN);

    assert!(matches!(result, Err(WorkloadError::TimeWentBackwards(3))));
}

#[test]
fn given_an_event_at_or_after_the_end_when_replaying_then_the_trace_is_rejected() {
    for (times, index) in [([10, 11], 0), ([9, 10], 1), ([9, 11], 1)] {
        let trace = times.map(|scheduled_ns| TraceEntry {
            scheduled_ns,
            message: message(7, 20),
        });

        let result = Replay::new(&trace, 10, NonZeroU32::MIN);

        assert_eq!(
            result.err(),
            Some(WorkloadError::OutsideDuration {
                index,
                scheduled_ns: times[index],
                duration_ns: 10,
            })
        );
    }
}
