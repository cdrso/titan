//! Per-event offer timings collected on the publisher's clock.

use crate::runner::OfferObservation;
use hdrhistogram::Histogram;
use std::ops::RangeInclusive;

/// One run's offer timings. Construct before starting the clock to allocate
/// all three histograms up front. Each event contributes at most once to
/// each distribution, even when the runner retries a burst many times.
#[derive(Default)]
pub struct OfferTimings {
    /// Time from the scheduled offer to the first attempt, including events
    /// that never get accepted. Earlier blocked offers can delay this attempt.
    pub first_attempt_lag: DelayDistribution,
    /// Time from the first attempt to the start of the accepting attempt.
    /// Events accepted immediately contribute zero.
    pub retry_delay: DelayDistribution,
    /// Time from the scheduled offer to the start of the accepting attempt.
    pub acceptance_lag: DelayDistribution,
    /// Events accepted on a retry, including retries with zero elapsed time.
    pub retried_events: u64,
}

impl OfferTimings {
    /// Pass each observation from one [run](crate::runner::run) exactly once.
    /// The runner supplies nonempty offers with a shared schedule time and
    /// monotonically ordered timestamps. This lets us account for the whole
    /// burst on its first attempt and only the accepted prefix on each attempt.
    pub fn record(&mut self, observation: OfferObservation<'_>) {
        let OfferObservation {
            offer,
            accepted,
            is_retry,
        } = observation;
        let scheduled_ns = offer.events[0].scheduled_ns;
        if !is_retry {
            self.first_attempt_lag.record(
                offer.first_attempt_ns - scheduled_ns,
                offer.events.len() as u64,
            );
        }

        if accepted == 0 {
            return;
        }
        let accepted = accepted as u64;
        if is_retry {
            self.retried_events += accepted;
        }
        self.retry_delay
            .record(offer.attempt_ns - offer.first_attempt_ns, accepted);
        self.acceptance_lag
            .record(offer.attempt_ns - scheduled_ns, accepted);
    }
}

/// A distribution of nanosecond delays weighted by event count.
pub struct DelayDistribution {
    histogram: Histogram<u64>,
    max_ns: Option<u64>,
}

impl Default for DelayDistribution {
    fn default() -> Self {
        // Three significant digits keep bucket widths within about 0.1%.
        // Cover every possible clock delta without resizing during a run.
        let histogram = Histogram::new_with_max(u64::MAX, 3)
            .expect("three significant digits fit the full u64 range");
        Self {
            histogram,
            max_ns: None,
        }
    }
}

impl DelayDistribution {
    fn record(&mut self, delay_ns: u64, count: u64) {
        self.histogram
            .record_n(delay_ns, count)
            .expect("the histogram covers every u64 delay");
        // A bucket's upper bound can exceed the largest observed delay.
        self.max_ns = self.max_ns.max(Some(delay_ns));
    }

    /// Number of events represented in the distribution.
    pub fn count(&self) -> u64 {
        self.histogram.len()
    }

    /// Exact largest observed delay, or `None` if no events contributed.
    pub fn max_ns(&self) -> Option<u64> {
        self.max_ns
    }

    /// Nonempty buckets in ascending order, with inclusive nanosecond bounds
    /// and the number of events in each bucket.
    pub fn buckets(&self) -> impl Iterator<Item = (RangeInclusive<u64>, u64)> {
        self.histogram.iter_recorded().map(|bucket| {
            let low = self.histogram.lowest_equivalent(bucket.value_iterated_to());
            let width = self.histogram.equivalent_range(low);
            // HDR's exclusive end saturates at u64::MAX in the last bucket.
            // Subtract before adding so the inclusive end always fits.
            let high = low + (width - 1);
            (low..=high, bucket.count_at_value())
        })
    }
}
