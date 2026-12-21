use std::{cell::Cell, num::NonZeroU32};
use titan_lab::runner::{
    Offer, OfferFailure, OfferObservation, RunFailure, RunStats, TransportAdapter, run,
};
use titan_lab::timing::{DelayDistribution, OfferTimings};
use titan_lab::{EventRate, MessageSpec, PayloadLen, Replay, Schedule, ScheduledEvent, TraceEntry};
use titan_node::RouteId;

const SECOND: u64 = 1_000_000_000;

fn message() -> MessageSpec {
    MessageSpec {
        route_id: RouteId::new(7).unwrap(),
        payload_len: PayloadLen::try_from(8).unwrap(),
    }
}

fn rate(events_per_second: u32) -> EventRate {
    EventRate::try_from(events_per_second).unwrap()
}

// Each read advances to the next scripted instant. Fail instead of spinning
// forever if the runner keeps waiting after the deadline.
fn clock<const N: usize>(times: [u64; N]) -> impl FnMut() -> u64 {
    let mut times = times.into_iter();
    move || times.next().expect("unexpected clock read")
}

#[derive(Debug)]
struct Attempt {
    events: Vec<ScheduledEvent>,
    first_attempt_ns: u64,
    attempt_ns: u64,
    polls_before: usize,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("connection lost")]
struct Disconnected;

#[derive(Default)]
struct Script<'a> {
    accept: std::vec::IntoIter<Result<usize, OfferFailure<Disconnected>>>,
    attempts: Vec<Attempt>,
    accepted: u64,
    polls: usize,
    fail_poll_at: Option<usize>,
    // By default a poll completes every accepted event.
    on_poll: Option<&'a dyn Fn(u64) -> u64>,
}

impl TransportAdapter for Script<'_> {
    type Error = Disconnected;

    fn offer(&mut self, offer: Offer<'_>) -> Result<usize, OfferFailure<Self::Error>> {
        self.attempts.push(Attempt {
            events: offer.events.to_vec(),
            first_attempt_ns: offer.first_attempt_ns,
            attempt_ns: offer.attempt_ns,
            polls_before: self.polls,
        });
        let result = self.accept.next().unwrap_or(Ok(offer.events.len()));
        self.accepted += match &result {
            Ok(count) => *count as u64,
            Err(failure) => failure.accepted as u64,
        };
        result
    }

    fn poll(&mut self) -> Result<u64, Self::Error> {
        self.polls += 1;
        if self.fail_poll_at == Some(self.polls) {
            return Err(Disconnected);
        }
        Ok(self
            .on_poll
            .map_or(self.accepted, |poll| poll(self.accepted)))
    }
}

#[test]
fn given_an_empty_schedule_when_running_then_no_events_are_offered_or_polled() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND - 1, rate(1), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script::default();

    let stats = run(workload, clock([0, 0]), &mut io, |_| {
        panic!("unexpected offer")
    })
    .unwrap();

    assert_eq!(stats, RunStats::default());
    assert!(io.attempts.is_empty());
    assert_eq!(io.polls, 0);
}

#[test]
fn given_a_late_wakeup_when_catching_up_then_original_burst_times_are_preserved() {
    let burst = NonZeroU32::new(4).unwrap();
    let pattern = [message()];
    let workload = Schedule::new(&pattern, 2 * SECOND, rate(9), burst)
        .unwrap()
        .workload();
    let mut io = Script::default();
    let now = clock([1000, 1000, 1750, 2400, 2950, 2950, 2950, 2950].map(|ms| ms * 1_000_000));

    let stats = run(workload, now, &mut io, |_| {}).unwrap();

    assert_eq!((stats.accepted, stats.completed), (18, 18));
    let bursts: Vec<_> = io
        .attempts
        .iter()
        .map(|a| (a.events.len(), a.events[0].scheduled_ns))
        .collect();
    assert_eq!(
        bursts,
        [
            (4, 0),
            (4, 444_444_444),
            (4, 888_888_888),
            (4, 1_333_333_332),
            (2, 1_777_777_776)
        ]
    );
}

#[test]
fn given_partial_sends_when_retrying_then_only_the_unsent_suffix_is_offered_after_polling() {
    let burst = NonZeroU32::new(30).unwrap();
    let pattern = [
        message(),
        MessageSpec {
            route_id: RouteId::new(8).unwrap(),
            payload_len: PayloadLen::try_from(44).unwrap(),
        },
    ];
    let workload = Schedule::new(&pattern, SECOND, rate(30), burst)
        .unwrap()
        .workload();
    let mut io = Script {
        accept: vec![Ok(15), Ok(10), Ok(5)].into_iter(),
        ..Script::default()
    };

    let stats = run(workload, clock([0, 1, 2, 3, 4, 5]), &mut io, |_| {}).unwrap();

    assert_eq!(stats.partial_offers, 2);
    assert_eq!((stats.accepted, stats.completed), (30, 30));
    let expected: Vec<_> = (0..30)
        .map(|id| ScheduledEvent {
            id,
            scheduled_ns: 0,
            message: pattern[id as usize % 2],
        })
        .collect();
    assert_eq!(io.attempts.len(), 3);
    for (attempt, start) in [0, 15, 25].into_iter().enumerate() {
        let offer = &io.attempts[attempt];
        assert_eq!(offer.events, expected[start..]);
        assert_eq!(offer.polls_before, attempt);
        assert_eq!(offer.first_attempt_ns, 1);
        assert_eq!(offer.attempt_ns, attempt as u64 + 1);
    }
}

#[test]
fn given_equal_timestamps_when_retrying_then_only_new_bursts_are_first_attempts() {
    let trace = [TraceEntry {
        scheduled_ns: 5,
        message: message(),
    }; 3];
    let limit = NonZeroU32::new(2).unwrap();
    let workload = Replay::new(&trace, SECOND, limit).unwrap().workload();
    let mut io = Script {
        accept: vec![Ok(0), Ok(1), Ok(1), Ok(1)].into_iter(),
        ..Script::default()
    };
    let now = clock([0, 5, 5, 5, 5, 5, 5]);
    let mut observations = Vec::new();

    run(workload, now, &mut io, |observation| {
        let events = observation.offer.events;
        observations.push((
            events[0].id,
            events.len(),
            observation.accepted,
            observation.is_retry,
        ));
    })
    .unwrap();

    // First event ID, offered count, accepted count, retry.
    assert_eq!(
        observations,
        [
            (0, 2, 0, false),
            (0, 2, 1, true),
            (1, 1, 1, true),
            (2, 1, 1, false),
        ]
    );
}

fn assert_delays(distribution: &DelayDistribution, expected: &[(u64, u64)]) {
    let mut buckets = distribution.buckets();
    for &(delay_ns, events) in expected {
        let (range, count) = buckets.next().expect("missing delay");
        assert!(
            range.contains(&delay_ns),
            "expected {delay_ns} ns, got {range:?}"
        );
        assert_eq!(count, events);
    }
    assert_eq!(buckets.next(), None);
}

#[test]
fn given_the_largest_delay_when_reading_buckets_then_the_last_range_includes_it() {
    let events = [ScheduledEvent {
        id: 0,
        scheduled_ns: 0,
        message: message(),
    }];
    let mut timings = OfferTimings::default();

    timings.record(OfferObservation {
        offer: Offer {
            events: &events,
            first_attempt_ns: u64::MAX,
            attempt_ns: u64::MAX,
        },
        accepted: 1,
        is_retry: false,
    });

    assert_delays(&timings.acceptance_lag, &[(u64::MAX, 1)]);
}

#[test]
fn given_partial_acceptance_when_recording_timings_then_each_event_counts_once() {
    let trace = [TraceEntry {
        scheduled_ns: 100,
        message: message(),
    }; 30];
    let workload = Replay::new(&trace, SECOND, NonZeroU32::new(30).unwrap())
        .unwrap()
        .workload();
    let mut io = Script {
        accept: vec![Ok(15), Ok(10), Ok(5)].into_iter(),
        ..Script::default()
    };
    let now = clock([0, 105, 112, 125, 130, 140]);
    let mut timings = OfferTimings::default();

    run(workload, now, &mut io, |observation| {
        timings.record(observation)
    })
    .unwrap();

    assert_delays(&timings.first_attempt_lag, &[(5, 30)]);
    assert_delays(&timings.retry_delay, &[(0, 15), (7, 10), (20, 5)]);
    assert_delays(&timings.acceptance_lag, &[(5, 15), (12, 10), (25, 5)]);
    assert_eq!(timings.retried_events, 15);
}

#[test]
fn given_a_retry_at_the_same_instant_when_recording_then_the_event_still_counts_as_retried() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(1), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script {
        accept: vec![Ok(0), Ok(1)].into_iter(),
        ..Script::default()
    };
    let now = clock([0, 25_000, 25_000, 26_000, 27_000]);
    let mut timings = OfferTimings::default();

    run(workload, now, &mut io, |observation| {
        timings.record(observation)
    })
    .unwrap();

    assert_eq!(timings.first_attempt_lag.count(), 1);
    assert_eq!(timings.acceptance_lag.max_ns(), Some(25_000));
    assert_eq!(timings.retry_delay.max_ns(), Some(0));
    assert_eq!(timings.retried_events, 1);
}

#[test]
fn given_a_blocked_event_when_grace_expires_then_only_first_attempt_lag_is_recorded() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(1), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script {
        accept: vec![Ok(0)].into_iter(),
        ..Script::default()
    };
    let deadline = 1_100_000_000;
    let now = clock([0, 5, deadline, deadline]);
    let mut timings = OfferTimings::default();

    let error = run(workload, now, &mut io, |observation| {
        timings.record(observation)
    })
    .unwrap_err();

    assert_eq!(error.cause, RunFailure::SendDeadline);
    assert_eq!(timings.first_attempt_lag.max_ns(), Some(5));
    assert_eq!(timings.retry_delay.count(), 0);
    assert_eq!(timings.acceptance_lag.max_ns(), None);
}

#[test]
fn given_a_partial_send_when_the_retry_fails_then_all_accepted_events_are_counted() {
    let burst = NonZeroU32::new(30).unwrap();
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(30), burst)
        .unwrap()
        .workload();
    let failure = OfferFailure {
        accepted: 10,
        error: Disconnected,
    };
    let mut io = Script {
        accept: vec![Ok(15), Err(failure)].into_iter(),
        ..Script::default()
    };
    let mut counts = Vec::new();
    let now = clock([0, 1, SECOND + 50]);

    let error = run(workload, now, &mut io, |observation| {
        counts.push(observation.accepted);
    })
    .unwrap_err();

    assert_eq!(counts, [15, 10]);
    assert_eq!(
        error.cause,
        RunFailure::Offer(OfferFailure {
            accepted: 10,
            error: Disconnected
        })
    );
    let stats = error.stats;
    assert_eq!((stats.accepted, stats.completed), (25, 15));
    assert_eq!(stats.partial_offers, 2);
    assert_eq!(stats.overrun_ns, 50);
    assert_eq!((io.attempts.len(), io.polls), (2, 1));
}

#[test]
fn given_a_failed_poll_when_draining_then_the_last_completion_count_is_preserved() {
    let burst = NonZeroU32::new(2).unwrap();
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(2), burst)
        .unwrap()
        .workload();
    let mut io = Script {
        accept: vec![Ok(1)].into_iter(),
        fail_poll_at: Some(2),
        ..Script::default()
    };

    let error = run(workload, clock([0, 1, 2, 3, 4]), &mut io, |_| {}).unwrap_err();

    assert_eq!(error.cause, RunFailure::Poll(Disconnected));
    assert_eq!((error.stats.accepted, error.stats.completed), (2, 1));
    assert_eq!(io.polls, 2);
}

#[test]
fn given_a_blocked_offer_when_the_reply_arrives_then_the_three_clock_boundaries_differ() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(1), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let now_ns = Cell::new(0);
    let mut ticks = [0, 5_000, 25_000, 26_000, 40_000]
        .into_iter()
        .inspect(|&ns| now_ns.set(ns));
    let observed_ns = Cell::new(None);
    let mut io = Script {
        accept: vec![Ok(0), Ok(1)].into_iter(),
        on_poll: Some(&|accepted| {
            if accepted == 1 {
                observed_ns.set(Some(now_ns.get()));
            }
            accepted
        }),
        ..Script::default()
    };

    let mut offer_times = Vec::new();
    let now = || ticks.next().unwrap();

    let stats = run(workload, now, &mut io, |observation| {
        let offer = observation.offer;
        offer_times.push((offer.first_attempt_ns, offer.attempt_ns));
    })
    .unwrap();

    assert_eq!(offer_times, [(5_000, 5_000), (5_000, 25_000)]);
    let reply_ns = observed_ns.get().unwrap();
    assert_eq!(reply_ns, 40_000);
    assert_eq!(stats.partial_offers, 1);
    assert_eq!(stats.completed, 1);
    let accepted = &io.attempts[1];
    assert_eq!(accepted.polls_before, 1);
    assert_eq!(accepted.events, io.attempts[0].events);
    assert_eq!(reply_ns - accepted.events[0].scheduled_ns, 40_000);
    assert_eq!(reply_ns - accepted.first_attempt_ns, 35_000);
    assert_eq!(reply_ns - accepted.attempt_ns, 15_000);
}

#[test]
fn given_a_wakeup_during_grace_when_sending_then_replies_are_polled_before_the_late_offer() {
    let pattern = [message()];
    for late in [SECOND, 1_050_000_000, 1_099_999_999] {
        let workload = Schedule::new(&pattern, SECOND, rate(2), NonZeroU32::MIN)
            .unwrap()
            .workload();
        let mut io = Script::default();
        let now = clock([0, 0, late, late, late, late + SECOND]);

        let stats = run(workload, now, &mut io, |_| {}).unwrap();

        assert_eq!((stats.accepted, stats.completed), (2, 2));
        assert_eq!(stats.overrun_ns, late - SECOND);
        assert_eq!(io.attempts[1].events[0].scheduled_ns, SECOND / 2);
        assert_eq!(io.attempts[1].attempt_ns, late);
        assert_eq!(io.attempts[1].polls_before, 1);
    }
}

#[test]
fn given_an_offer_started_before_grace_expires_when_it_finishes_late_then_it_counts() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(1), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script::default();
    let deadline = 1_100_000_000;
    // Poll during grace, start the offer 1 ns before expiry and finish 1 ns after.
    let now = clock([0, deadline - 1, deadline - 1, deadline + 1, deadline + 1]);

    let stats = run(workload, now, &mut io, |_| {}).unwrap();

    assert_eq!(io.attempts[0].attempt_ns, deadline - 1);
    assert_eq!(stats.overrun_ns, deadline + 1 - SECOND);
    assert_eq!((stats.accepted, stats.completed), (1, 1));
}

#[test]
fn given_a_blocked_offer_when_grace_expires_then_the_runner_stops_retrying() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(1), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script {
        accept: vec![Ok(0)].into_iter(),
        ..Script::default()
    };
    let deadline = 1_100_000_000;

    let error = run(workload, clock([0, 0, deadline, deadline]), &mut io, |_| {}).unwrap_err();

    assert_eq!(error.cause, RunFailure::SendDeadline);
    assert_eq!(error.stats.partial_offers, 1);
    assert_eq!(error.stats.accepted, 0);
    assert_eq!((io.attempts.len(), io.polls), (1, 1));
}

#[test]
fn given_expired_grace_when_the_target_is_missed_then_the_short_run_fails_after_drain() {
    let pattern = [message()];
    let burst = NonZeroU32::new(30).unwrap();
    let workload = Schedule::new(&pattern, 10 * SECOND, rate(100), burst)
        .unwrap()
        .workload();
    let mut io = Script {
        accept: vec![Ok(15), Ok(10), Ok(5)].into_iter(),
        ..Script::default()
    };
    // Start at 500 ms. The clock jumps past the deadline after four full bursts.
    let now =
        clock([500, 500, 501, 778, 6751, 9200, 9201, 12000, 12001, 12001].map(|ms| ms * 1_000_000));

    let error = run(workload, now, &mut io, |_| {}).unwrap_err();

    assert_eq!(error.cause, RunFailure::SendDeadline);
    assert_eq!((error.stats.accepted, error.stats.completed), (120, 120));
    let requests: Vec<_> = io
        .attempts
        .iter()
        .map(|a| (a.events.len(), a.events[0].scheduled_ns))
        .collect();
    assert_eq!(
        requests,
        [
            (30, 0),
            (15, 0),
            (5, 0),
            (30, 300_000_000),
            (30, 600_000_000),
            (30, 900_000_000)
        ]
    );
}

#[test]
fn given_a_missed_send_deadline_when_polling_fails_then_the_transport_error_takes_precedence() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(2), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script {
        fail_poll_at: Some(1),
        ..Script::default()
    };
    let deadline = 1_100_000_000;
    let now = clock([0, 0, deadline, deadline, deadline]);

    let error = run(workload, now, &mut io, |_| {}).unwrap_err();

    assert_eq!(error.cause, RunFailure::Poll(Disconnected));
    assert_eq!((error.stats.accepted, error.stats.completed), (1, 0));
}

#[test]
fn given_a_missed_send_deadline_when_drain_times_out_then_the_send_deadline_takes_precedence() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(2), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script {
        on_poll: Some(&|_| 0),
        ..Script::default()
    };
    let send_deadline = 1_100_000_000;
    let drain_deadline = send_deadline + 3 * SECOND;
    let now = clock([
        0,
        0,
        send_deadline,
        send_deadline,
        drain_deadline - 1,
        drain_deadline,
    ]);

    let error = run(workload, now, &mut io, |_| {}).unwrap_err();

    assert_eq!(error.cause, RunFailure::SendDeadline);
    assert_eq!((error.stats.accepted, error.stats.completed), (1, 0));
    assert_eq!(io.polls, 1);
}

#[test]
fn given_excess_completions_when_waiting_then_the_next_offer_is_never_sent() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(2), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script {
        on_poll: Some(&|_| 2),
        ..Script::default()
    };
    let now = clock([0, 0, 1, SECOND / 2, SECOND / 2]);

    let error = run(workload, now, &mut io, |_| {}).unwrap_err();

    assert_eq!(error.cause, RunFailure::InvalidCompletion { reported: 2 });
    assert_eq!((error.stats.accepted, error.stats.completed), (1, 0));
    assert_eq!(io.attempts.len(), 1);
}

#[test]
fn given_a_completed_event_when_the_count_decreases_then_the_last_valid_count_is_kept() {
    let pattern = [message()];
    let burst = NonZeroU32::new(2).unwrap();
    let workload = Schedule::new(&pattern, SECOND, rate(2), burst)
        .unwrap()
        .workload();
    let counts = std::cell::RefCell::new([1, 0, 2].into_iter());
    let mut io = Script {
        accept: vec![Ok(1), Ok(0), Ok(1)].into_iter(),
        on_poll: Some(&|_| counts.borrow_mut().next().unwrap()),
        ..Script::default()
    };

    let error = run(workload, clock([0, 1, 2, 3, 4, 5]), &mut io, |_| {}).unwrap_err();

    assert_eq!(error.cause, RunFailure::InvalidCompletion { reported: 0 });
    assert_eq!((error.stats.accepted, error.stats.completed), (1, 1));
    assert_eq!(io.polls, 2);
}

#[test]
fn given_excess_completions_when_draining_then_the_run_fails() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(1), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script {
        on_poll: Some(&|_| 2),
        ..Script::default()
    };

    let error = run(workload, clock([0, 1, 2, 3]), &mut io, |_| {}).unwrap_err();

    assert_eq!(error.cause, RunFailure::InvalidCompletion { reported: 2 });
    assert_eq!((error.stats.accepted, error.stats.completed), (1, 0));
}

#[test]
fn given_a_poll_started_before_drain_expires_when_it_finishes_late_then_the_reply_counts() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(1), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let deadline = 3 * SECOND;
    let now = Cell::new(0);
    let mut ticks = [0, 0, 0, deadline - 1].into_iter();
    let mut io = Script {
        on_poll: Some(&|accepted| {
            now.set(deadline + 1);
            accepted
        }),
        ..Script::default()
    };

    let stats = run(
        workload,
        || ticks.next().unwrap_or(now.get()),
        &mut io,
        |_| {},
    )
    .unwrap();

    assert_eq!(io.polls, 1);
    assert_eq!(stats.completed, 1);
}

#[test]
fn given_a_missing_reply_when_three_seconds_elapse_then_the_drain_fails() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(1), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script {
        on_poll: Some(&|_| 0),
        ..Script::default()
    };
    let now = clock([0, 0, 0, 3 * SECOND - 1, 3 * SECOND]);

    let error = run(workload, now, &mut io, |_| {}).unwrap_err();

    assert_eq!(error.cause, RunFailure::CompletionMismatch);
    assert_eq!((error.stats.accepted, error.stats.completed), (1, 0));
    assert_eq!(io.polls, 1);
}

#[test]
fn given_tied_trace_times_when_replaying_then_offers_are_bounded_and_never_early() {
    let trace = [5, 5, 5, 10].map(|scheduled_ns| TraceEntry {
        scheduled_ns,
        message: message(),
    });
    let limit = NonZeroU32::new(2).unwrap();
    let workload = Replay::new(&trace, SECOND, limit).unwrap().workload();
    let mut io = Script::default();
    let now = clock([0, 0, 5, 5, 6, 10, 11, 12]);

    run(workload, now, &mut io, |_| {}).unwrap();

    let offers: Vec<_> = io
        .attempts
        .iter()
        .map(|a| (a.events[0].id, a.events.len(), a.attempt_ns))
        .collect();
    assert_eq!(offers, [(0, 2, 5), (2, 1, 5), (3, 1, 10)]);
}

#[test]
fn given_a_partial_offer_when_the_retry_overreports_then_only_valid_progress_is_counted() {
    let burst = NonZeroU32::new(2).unwrap();
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(2), burst)
        .unwrap()
        .workload();
    let mut io = Script {
        accept: vec![Ok(1), Ok(2)].into_iter(),
        ..Script::default()
    };
    let mut counts = Vec::new();

    let error = run(workload, clock([0, 1, 2]), &mut io, |observation| {
        counts.push(observation.accepted);
    })
    .unwrap_err();

    assert_eq!(counts, [1]);
    assert_eq!(
        error.cause,
        RunFailure::InvalidAcceptance {
            offered: 1,
            accepted: 2
        }
    );
    assert_eq!(
        error.stats,
        RunStats {
            accepted: 1,
            completed: 1,
            partial_offers: 1,
            overrun_ns: 0
        }
    );
}

#[test]
fn given_a_clock_regression_when_waiting_then_earlier_progress_is_preserved() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(2), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script::default();

    let error = run(workload, clock([0, 1, 5, 4]), &mut io, |_| {}).unwrap_err();

    assert_eq!(error.cause, RunFailure::ClockWentBackwards);
    assert_eq!((error.stats.accepted, error.stats.completed), (1, 1));
}

#[test]
fn given_a_clock_regression_when_starting_then_all_counters_are_zero() {
    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(1), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let mut io = Script::default();

    let error = run(workload, clock([1, 0]), &mut io, |_| {}).unwrap_err();

    assert_eq!(error.cause, RunFailure::ClockWentBackwards);
    assert_eq!(error.stats, RunStats::default());
}

#[test]
fn given_an_owned_recorder_when_sending_ends_then_cleanup_is_excluded_from_overrun() {
    struct Recorder<'a> {
        now: &'a Cell<u64>,
    }

    impl Recorder<'_> {
        fn record(&self) {
            self.now.set(SECOND);
        }
    }

    impl Drop for Recorder<'_> {
        fn drop(&mut self) {
            // Only cleanup takes the clock past the scheduled duration.
            self.now.set(SECOND + 1);
        }
    }

    let pattern = [message()];
    let workload = Schedule::new(&pattern, SECOND, rate(1), NonZeroU32::MIN)
        .unwrap()
        .workload();
    let now = Cell::new(0);
    let recorder = Recorder { now: &now };
    let mut io = Script::default();

    let stats = run(workload, || now.get(), &mut io, move |_| recorder.record()).unwrap();

    assert_eq!(now.get(), SECOND + 1);
    assert_eq!(stats.overrun_ns, 0);
}
