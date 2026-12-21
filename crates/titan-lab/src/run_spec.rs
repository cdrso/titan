use crate::verifier::{ReaderVerifier, VerificationError};
use crate::{MessageSpec, PayloadMode, Replay, Schedule, ScheduledEvent, Workload, WorkloadError};
use serde::Serialize;
use titan_node::{ClientId, Topology};

/// What a run must demonstrate to pass its correctness checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunRequirement {
    /// The calibration harness must verify every planned event locally.
    LocalVerification,
    /// The transport must accept every event and each receiver must verify
    /// its deliveries independently over the declared observation interval.
    ObservedDelivery,
    /// The supervisor must verify that every required reader finished its
    /// callbacks and released any borrowed payloads.
    CallbackCompletion,
    /// The publisher must receive confirmation that all required readers
    /// finished. The session must close cleanly with no late duplicates
    /// during the observation interval.
    GroupConfirmation,
}

/// A [`Schedule`] or [`Replay`] checked against the topology for one experiment.
///
/// The topology determines which readers must participate. The workload
/// determines what each reader receives, which may be zero events. The
/// [requirement](RunRequirement) fixes the success criteria before execution.
#[derive(Serialize)]
pub struct RunSpec<'a, S> {
    topology: &'a Topology,
    #[serde(rename = "workload")]
    source: S,
    #[serde(rename = "payload_mode")]
    mode: PayloadMode,
    requirement: RunRequirement,
}

impl<'a, S: WorkloadSource> RunSpec<'a, S> {
    /// Check every route in the pattern or trace before starting the run.
    /// A short run may end before it reaches every entry in a repeating pattern.
    pub fn new(
        topology: &'a Topology,
        source: S,
        mode: PayloadMode,
        requirement: RunRequirement,
    ) -> Result<Self, WorkloadError> {
        let routes = topology.routes();
        for message in source.messages() {
            if !routes.iter().any(|route| route.id == message.route_id) {
                return Err(WorkloadError::UnknownRoute(message.route_id));
            }
        }
        Ok(Self {
            topology,
            source,
            mode,
            requirement,
        })
    }

    /// Number of planned publications across all routes, regardless of fan-out.
    pub fn planned_events(&self) -> u64 {
        self.source.event_count()
    }

    /// Start a fresh traversal of the publisher's planned events.
    pub fn workload(&self) -> Workload<impl Iterator<Item = ScheduledEvent>> {
        self.source.workload()
    }

    /// Payload preparation mode shared by the publisher and all readers.
    pub fn payload_mode(&self) -> PayloadMode {
        self.mode
    }

    /// Evidence required to establish correctness for this experiment.
    pub fn requirement(&self) -> RunRequirement {
        self.requirement
    }

    /// All required readers, including those on idle routes.
    pub fn readers(&self) -> impl Iterator<Item = ClientId> {
        self.topology
            .routes()
            .iter()
            .flat_map(|route| route.readers.iter().copied())
    }

    /// Check one reader against an independent traversal of this workload.
    pub fn verifier(
        &self,
        reader: ClientId,
    ) -> Result<ReaderVerifier<impl Iterator<Item = ScheduledEvent>>, VerificationError> {
        ReaderVerifier::new(self.workload(), self.topology, reader, self.mode)
    }
}

// Keep this trait inside the private module. RunSpec relies on messages()
// covering every route that workload() can emit.
pub trait WorkloadSource {
    fn event_count(&self) -> u64;
    fn messages(&self) -> impl Iterator<Item = MessageSpec>;
    fn workload(&self) -> Workload<impl Iterator<Item = ScheduledEvent>>;
}

impl WorkloadSource for Schedule<'_> {
    fn event_count(&self) -> u64 {
        Schedule::event_count(self)
    }

    fn messages(&self) -> impl Iterator<Item = MessageSpec> {
        self.pattern.iter().copied()
    }

    fn workload(&self) -> Workload<impl Iterator<Item = ScheduledEvent>> {
        Schedule::workload(self)
    }
}

impl WorkloadSource for Replay<'_> {
    fn event_count(&self) -> u64 {
        self.trace.len() as u64
    }

    fn messages(&self) -> impl Iterator<Item = MessageSpec> {
        self.trace.iter().map(|entry| entry.message)
    }

    fn workload(&self) -> Workload<impl Iterator<Item = ScheduledEvent>> {
        Replay::workload(self)
    }
}
