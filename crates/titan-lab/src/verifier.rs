//! Check one reader's deliveries against an independently generated workload.

use crate::{EventId, PayloadMode, ScheduledEvent, Workload, seeded_words};
use serde::{Serialize, Serializer};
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
    reader_id: ClientId,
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
            reader_id: reader,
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

    /// Report this reader's outcome even if an earlier delivery failed.
    /// An incomplete sequence fails at the first missing event.
    pub fn finish(mut self) -> ReaderReport {
        let outcome = match self.next_expected() {
            Err(error) => Err(error),
            Ok(Some(event)) => Err(VerificationError::MissingEvent(event.id)),
            Ok(None) => Ok(()),
        };
        ReaderReport {
            reader_id: self.reader_id,
            outcome,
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

/// One reader's final verification result, including readers on idle routes.
/// In JSON, `failure` is null on success and records the first error otherwise.
#[must_use = "keep the report so the run can account for this reader"]
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct ReaderReport {
    reader_id: ClientId,
    #[serde(rename = "failure", serialize_with = "serialize_outcome")]
    outcome: Result<(), VerificationError>,
}

fn serialize_outcome<S: Serializer>(
    outcome: &Result<(), VerificationError>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    outcome.as_ref().err().serialize(serializer)
}

impl ReaderReport {
    /// The reader selected when this verifier was created.
    pub fn reader_id(&self) -> ClientId {
        self.reader_id
    }

    /// Success if this reader received exactly its expected sequence.
    pub fn outcome(&self) -> Result<(), VerificationError> {
        self.outcome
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error, Serialize)]
#[serde(tag = "kind", content = "details", rename_all = "snake_case")]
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
