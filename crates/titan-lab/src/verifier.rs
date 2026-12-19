//! Check one reader's deliveries against an independently generated workload.

use crate::{EventId, PayloadMode, ScheduledEvent, Workload, seeded_words};
use titan_node::{ClientId, RouteId, Topology};

/// Verifies deliveries in order for one required reader.
///
/// The workload assigns event IDs across all routes. If events 0, 2 and 3
/// belong to this reader's route and event 1 belongs to another route, the
/// reader must receive 0, 2 and 3 in that order.
///
/// Create a verifier with [`RunSpec::verifier`](crate::RunSpec::verifier).
/// Call [`verify`](Self::verify) for every delivery and [`finish`](Self::finish)
/// after draining. The first failure is permanent.
pub struct ReaderVerifier<I> {
    events: I,
    route_id: RouteId,
    mode: PayloadMode,
    failure: Option<VerificationError>,
}

impl<I: Iterator<Item = ScheduledEvent>> ReaderVerifier<I> {
    /// Resolve the reader's route once. Each reader needs a fresh workload
    /// generated from the same inputs as the publisher.
    pub(crate) fn new(
        workload: Workload<I>,
        topology: &Topology,
        reader: ClientId,
        mode: PayloadMode,
    ) -> Result<Self, VerificationError> {
        let route = topology
            .routes()
            .iter()
            .find(|route| route.readers.contains(&reader))
            .ok_or(VerificationError::UnknownReader(reader))?;

        Ok(Self {
            events: workload.into_iter(),
            route_id: route.id,
            mode,
            failure: None,
        })
    }

    /// Check the observed route, length and event ID. Seeded runs also check
    /// every byte after the ID. Later calls return the original failure.
    pub fn verify(&mut self, route_id: RouteId, payload: &[u8]) -> Result<(), VerificationError> {
        let result = match self.next_expected()? {
            Some(event) => verify_event(event, self.mode, route_id, payload),
            None => Err(VerificationError::UnexpectedDelivery),
        };
        self.failure = result.err();
        result
    }

    /// Return the first failure or identify the first event still missing.
    pub fn finish(mut self) -> Result<(), VerificationError> {
        match self.next_expected()? {
            Some(event) => Err(VerificationError::MissingEvent(event.id)),
            None => Ok(()),
        }
    }

    fn next_expected(&mut self) -> Result<Option<ScheduledEvent>, VerificationError> {
        if let Some(error) = self.failure {
            return Err(error);
        }
        Ok(self
            .events
            .find(|event| event.message.route_id == self.route_id))
    }
}

fn verify_event(
    event: ScheduledEvent,
    mode: PayloadMode,
    route_id: RouteId,
    payload: &[u8],
) -> Result<(), VerificationError> {
    if route_id != event.message.route_id {
        return Err(VerificationError::WrongRoute {
            expected: event.message.route_id,
            actual: route_id,
        });
    }
    let expected = event.message.payload_len.get();
    if payload.len() != expected {
        return Err(VerificationError::WrongLength {
            event: event.id,
            expected,
            actual: payload.len(),
        });
    }
    let (id, body) = payload
        .split_first_chunk()
        .expect("the length matches PayloadLen, which always fits an event ID");
    let actual = EventId::from_le_bytes(*id);
    if actual != event.id {
        return Err(VerificationError::WrongId {
            expected: event.id,
            actual,
        });
    }

    match mode {
        PayloadMode::IdOnly => Ok(()),
        PayloadMode::Seeded { seed } => {
            let chunks = body.chunks(size_of::<u64>());
            for (chunk, bytes) in chunks.zip(seeded_words(seed, event.id)) {
                if chunk != &bytes[..chunk.len()] {
                    return Err(VerificationError::CorruptBody(event.id));
                }
            }
            Ok(())
        }
    }
}

/// A reader setup error or the first difference from its expected sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum VerificationError {
    #[error("client {0} is not a reader in the topology")]
    UnknownReader(ClientId),
    #[error("received a delivery after the expected sequence ended")]
    UnexpectedDelivery,
    #[error("expected route {expected}, received route {actual}")]
    WrongRoute { expected: RouteId, actual: RouteId },
    #[error("expected {expected} bytes for event {event}, received {actual}")]
    WrongLength {
        event: EventId,
        expected: usize,
        actual: usize,
    },
    #[error("expected event {expected}, received event {actual}")]
    WrongId { expected: EventId, actual: EventId },
    #[error("payload body differs from the seeded bytes for event {0}")]
    CorruptBody(EventId),
    #[error("reader finished before receiving event {0}")]
    MissingEvent(EventId),
}
