mod common;

use common::{id, message, schedule, topology, topology_with_price_readers};
use std::{convert::Infallible, num::NonZeroU32};
use titan_lab::EvaluationError::Participation;
use titan_lab::PayloadMode::{IdOnly, Seeded};
use titan_lab::RunRequirement::{
    CallbackCompletion, GroupConfirmation, LocalVerification, ObservedDelivery,
};
use titan_lab::runner::{
    Offer, OfferFailure, RunError, RunFailure, RunStats, TransportAdapter, run,
};
use titan_lab::timing::OfferTimings;
use titan_lab::{
    EvaluationError, ParticipationError, Replay, RunSpec, ScheduledEvent, TraceEntry, Workload,
    evaluate_run,
};

#[derive(Default)]
struct TestAdapter {
    blocks_remaining: u64,
    completed: u64,
}

impl TransportAdapter for TestAdapter {
    type Error = Infallible;

    fn offer(&mut self, offer: Offer<'_>) -> Result<usize, OfferFailure<Self::Error>> {
        if self.blocks_remaining > 0 {
            self.blocks_remaining -= 1;
            return Ok(0);
        }
        self.completed += offer.events.len() as u64;
        Ok(offer.events.len())
    }

    fn poll(&mut self) -> Result<u64, Self::Error> {
        Ok(self.completed)
    }
}

fn run_immediately(
    workload: Workload<impl Iterator<Item = ScheduledEvent>>,
) -> (Result<RunStats, RunError<Infallible>>, OfferTimings) {
    let mut timings = OfferTimings::default();
    let mut ticks = 0..;
    let execution = run(
        workload,
        || ticks.next().unwrap(),
        &mut TestAdapter::default(),
        |observation| timings.record(observation),
    );
    (execution, timings)
}

#[test]
fn given_an_empty_run_when_transport_evidence_is_required_then_matching_counts_are_insufficient() {
    let topology = topology();
    for requirement in [ObservedDelivery, CallbackCompletion, GroupConfirmation] {
        let replay = Replay::new(&[], 1, NonZeroU32::MIN).unwrap();
        let spec = RunSpec::new(&topology, replay, IdOnly, requirement).unwrap();
        let (execution, timings) = run_immediately(spec.workload());
        let reports = [201, 202, 203].map(|reader| spec.verifier(id(reader)).unwrap().finish());

        let result = evaluate_run(&spec, &execution, &timings, &reports);

        assert_eq!(result, Err(EvaluationError::MissingEvidence(requirement)));
    }
}

#[test]
fn given_an_empty_replay_when_the_clock_regresses_then_matching_counts_cannot_hide_failure() {
    let topology = topology();
    let replay = Replay::new(&[], 1, NonZeroU32::MIN).unwrap();
    let spec = RunSpec::new(&topology, replay, IdOnly, LocalVerification).unwrap();
    let reports = [201, 202, 203].map(|reader| spec.verifier(id(reader)).unwrap().finish());
    let timings = OfferTimings::default();
    let mut ticks = [100, 99].into_iter();
    let failed = run(
        spec.workload(),
        || ticks.next().unwrap(),
        &mut TestAdapter::default(),
        |_| {},
    );
    let successful = run(spec.workload(), || 100, &mut TestAdapter::default(), |_| {});

    let result = evaluate_run(&spec, &failed, &timings, &reports);

    assert_eq!(
        result,
        Err(EvaluationError::Execution(&RunFailure::ClockWentBackwards))
    );
    assert_eq!(
        &failed.as_ref().unwrap_err().stats,
        successful.as_ref().unwrap()
    );
    assert_eq!(evaluate_run(&spec, &successful, &timings, &reports), Ok(()));
}

#[test]
fn given_two_readers_on_one_route_when_evaluating_then_one_publication_counts_once() {
    let topology = topology();
    let pattern = [message(7, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), IdOnly, LocalVerification).unwrap();
    let (execution, timings) = run_immediately(spec.workload());
    let [first, second] = [201, 202].map(|reader| {
        let mut verifier = spec.verifier(id(reader)).unwrap();
        verifier.verify(id(7), &0_u64.to_le_bytes()).unwrap();
        verifier.finish()
    });
    let reports = [first, second, spec.verifier(id(203)).unwrap().finish()];

    let complete = evaluate_run(&spec, &execution, &timings, &reports);
    let missing = evaluate_run(&spec, &execution, &timings, &reports[..2]);

    assert_eq!(complete, Ok(()));
    assert_eq!(
        missing,
        Err(Participation(ParticipationError::MissingReport(id(203))))
    );
}

#[test]
fn given_a_repeating_pattern_when_counts_disagree_then_the_full_schedule_is_required() {
    let topology = topology();
    let pattern = [message(7, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 3), IdOnly, LocalVerification).unwrap();
    let timings = OfferTimings::default();

    for (accepted, completed) in [(1, 1), (3, 2), (4, 4)] {
        let execution: Result<_, RunError<Infallible>> = Ok(RunStats {
            accepted,
            completed,
            ..RunStats::default()
        });

        let result = evaluate_run(&spec, &execution, &timings, &[]);

        assert_eq!(
            result,
            Err(EvaluationError::EventCounts {
                planned: 3,
                accepted,
                completed
            })
        );
    }
}

#[test]
fn given_inconsistent_timings_when_evaluating_then_the_counts_identify_the_mismatch() {
    let topology = topology();
    let trace = [TraceEntry {
        scheduled_ns: 0,
        message: message(8, 8),
    }];
    let replay = Replay::new(&trace, 1, NonZeroU32::MIN).unwrap();
    let spec = RunSpec::new(&topology, replay, IdOnly, LocalVerification).unwrap();
    let (execution, mut timings) = run_immediately(spec.workload());

    let check = |timings: &OfferTimings| evaluate_run(&spec, &execution, timings, &[]);
    let expected = |first_attempts, retry_delays, acceptance_lags, retried_events| {
        Err(EvaluationError::TimingCounts {
            planned: 1,
            first_attempts,
            retry_delays,
            acceptance_lags,
            retried_events,
        })
    };

    let saved = std::mem::take(&mut timings.first_attempt_lag);
    assert_eq!(check(&timings), expected(0, 1, 1, 0));
    timings.first_attempt_lag = saved;

    let saved = std::mem::take(&mut timings.retry_delay);
    assert_eq!(check(&timings), expected(1, 0, 1, 0));
    timings.retry_delay = saved;

    let saved = std::mem::take(&mut timings.acceptance_lag);
    assert_eq!(check(&timings), expected(1, 1, 0, 0));
    timings.acceptance_lag = saved;

    timings.retried_events = 2;
    assert_eq!(check(&timings), expected(1, 1, 1, 2));
}

#[test]
fn given_a_late_blocked_offer_when_replaying_then_the_retry_and_next_event_keep_their_schedule() {
    let topology = topology();
    let trace = [100, 130].map(|scheduled_ns| TraceEntry {
        scheduled_ns,
        message: message(8, 16),
    });
    for mode in [IdOnly, Seeded { seed: 42 }] {
        let replay = Replay::new(&trace, 200, NonZeroU32::MIN).unwrap();
        let spec = RunSpec::new(&topology, replay, mode, LocalVerification).unwrap();
        let mut trades = spec.verifier(id(203)).unwrap();
        let mut adapter = TestAdapter {
            blocks_remaining: 1,
            ..TestAdapter::default()
        };
        let mut ticks = [0, 120, 145, 160, 165, 170].into_iter();
        let mut timings = OfferTimings::default();
        let mut attempts = Vec::new();
        let mut buffer = [0; 16];

        let execution = run(
            spec.workload(),
            || ticks.next().unwrap(),
            &mut adapter,
            |observation| {
                let offer = observation.offer;
                let event = offer.events[0];
                attempts.push((event.id, event.scheduled_ns));
                if observation.accepted == 1 {
                    let payload = spec
                        .payload_mode()
                        .write_payload(event, &mut buffer)
                        .unwrap();
                    trades.verify(event.message.route_id, payload).unwrap();
                }
                timings.record(observation);
            },
        );
        let reports = [
            trades.finish(),
            spec.verifier(id(201)).unwrap().finish(),
            spec.verifier(id(202)).unwrap().finish(),
        ];

        // Event 1 was already due when event 0 succeeded on retry at 145 ns.
        assert_eq!(attempts, [(0, 100), (0, 100), (1, 130)]);
        assert_eq!(timings.first_attempt_lag.max_ns(), Some(30));
        assert_eq!(timings.retry_delay.max_ns(), Some(25));
        assert_eq!(timings.acceptance_lag.max_ns(), Some(45));
        assert_eq!(evaluate_run(&spec, &execution, &timings, &reports), Ok(()));
    }
}

#[test]
fn given_one_event_when_evaluating_then_retry_evidence_must_agree() {
    let topology = topology();
    let pattern = [message(8, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), IdOnly, LocalVerification).unwrap();
    let mut trades = spec.verifier(id(203)).unwrap();
    trades.verify(id(8), &0_u64.to_le_bytes()).unwrap();
    let reports = [
        trades.finish(),
        spec.verifier(id(201)).unwrap().finish(),
        spec.verifier(id(202)).unwrap().finish(),
    ];

    for (partial_offers, incorrect_retries) in [(0, 1), (3, 0)] {
        let mut adapter = TestAdapter {
            blocks_remaining: partial_offers,
            ..TestAdapter::default()
        };
        let mut timings = OfferTimings::default();
        let execution = run(spec.workload(), || 0, &mut adapter, |o| timings.record(o));

        let valid = evaluate_run(&spec, &execution, &timings, &reports);
        timings.retried_events = incorrect_retries;
        let invalid = evaluate_run(&spec, &execution, &timings, &reports);

        assert_eq!(valid, Ok(()));
        assert_eq!(
            invalid,
            Err(EvaluationError::RetryMismatch {
                partial_offers,
                retried_events: incorrect_retries,
            })
        );
    }
}

#[test]
fn given_idle_readers_when_checking_reports_then_each_must_still_report() {
    let topology = topology();
    let pattern = [message(8, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), IdOnly, LocalVerification).unwrap();
    let (execution, timings) = run_immediately(spec.workload());
    let mut trades = spec.verifier(id(203)).unwrap();
    trades.verify(id(8), &0_u64.to_le_bytes()).unwrap();
    let reports = [
        trades.finish(),
        spec.verifier(id(201)).unwrap().finish(),
        spec.verifier(id(202)).unwrap().finish(),
    ];

    let empty = evaluate_run(&spec, &execution, &timings, &[]);
    let missing = evaluate_run(&spec, &execution, &timings, &reports[..2]);
    let complete = evaluate_run(&spec, &execution, &timings, &reports);

    assert_eq!(
        empty,
        Err(Participation(ParticipationError::MissingReport(id(201))))
    );
    assert_eq!(
        missing,
        Err(Participation(ParticipationError::MissingReport(id(202))))
    );
    assert_eq!(complete, Ok(()));
}

#[test]
fn given_a_duplicate_replacing_a_reader_when_counts_match_then_the_duplicate_is_reported() {
    let topology = topology();
    let replay = Replay::new(&[], 1, NonZeroU32::MIN).unwrap();
    let spec = RunSpec::new(&topology, replay, IdOnly, LocalVerification).unwrap();
    let (execution, timings) = run_immediately(spec.workload());
    let reports = [202, 201, 202].map(|reader| spec.verifier(id(reader)).unwrap().finish());

    let result = evaluate_run(&spec, &execution, &timings, &reports);

    assert_eq!(
        result,
        Err(Participation(ParticipationError::DuplicateReport(id(202))))
    );
}

#[test]
fn given_unexpected_readers_when_report_order_changes_then_the_same_reader_is_reported() {
    let topology = topology();
    let other = topology_with_price_readers(vec![id(204), id(205)]);
    let pattern = [message(8, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), IdOnly, LocalVerification).unwrap();
    let (execution, timings) = run_immediately(spec.workload());
    let foreign = RunSpec::new(&other, schedule(&pattern, 1), IdOnly, LocalVerification).unwrap();
    let mut reports = [205, 204, 205].map(|reader| foreign.verifier(id(reader)).unwrap().finish());

    let first = evaluate_run(&spec, &execution, &timings, &reports);
    reports.rotate_left(1);
    let second = evaluate_run(&spec, &execution, &timings, &reports);

    assert_eq!(
        first,
        Err(Participation(ParticipationError::UnexpectedReader(id(204))))
    );
    assert_eq!(second, first);
}

#[test]
fn given_failed_readers_when_checking_reports_then_membership_errors_take_precedence() {
    let topology = topology();
    let pattern = [message(7, 8)];
    let spec = RunSpec::new(&topology, schedule(&pattern, 1), IdOnly, LocalVerification).unwrap();
    let (execution, timings) = run_immediately(spec.workload());
    let mut prices = spec.verifier(id(201)).unwrap();
    let error = prices.verify(id(7), &1_u64.to_le_bytes()).unwrap_err();
    let mut reports = [
        spec.verifier(id(202)).unwrap().finish(),
        prices.finish(),
        spec.verifier(id(203)).unwrap().finish(),
    ];

    let missing = evaluate_run(&spec, &execution, &timings, &reports[..2]);
    let complete = evaluate_run(&spec, &execution, &timings, &reports);
    reports.reverse();
    let reversed = evaluate_run(&spec, &execution, &timings, &reports);

    assert_eq!(
        missing,
        Err(Participation(ParticipationError::MissingReport(id(203))))
    );
    assert_eq!(
        complete,
        Err(Participation(ParticipationError::ReaderFailed {
            reader: id(201),
            error,
        }))
    );
    assert_eq!(reversed, complete);
}
