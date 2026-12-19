use crate::verifier::{ReaderReport, ReaderVerifier, VerificationError};
use crate::{MessageSpec, PayloadMode, Replay, Schedule, ScheduledEvent, Workload, WorkloadError};
use titan_node::{ClientId, Topology};

/// A [`Schedule`] or [`Replay`] checked against the topology for one experiment.
///
/// The topology determines which readers must participate. The workload
/// determines what each reader receives, which may be zero events.
pub struct RunSpec<'a, S> {
    topology: &'a Topology,
    source: S,
    mode: PayloadMode,
}

impl<'a, S: WorkloadSource> RunSpec<'a, S> {
    /// Check every route in the pattern or trace before starting the run.
    /// A short run may end before it reaches every entry in a repeating pattern.
    pub fn new(
        topology: &'a Topology,
        source: S,
        mode: PayloadMode,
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
        })
    }

    /// Start a fresh traversal of the publisher's planned events.
    pub fn workload(&self) -> Workload<impl Iterator<Item = ScheduledEvent>> {
        self.source.workload()
    }

    /// Payload preparation mode shared by the publisher and all readers.
    pub fn payload_mode(&self) -> PayloadMode {
        self.mode
    }

    /// All required readers, including those on idle routes.
    pub fn readers(&self) -> impl Iterator<Item = ClientId> {
        self.topology
            .routes()
            .iter()
            .flat_map(|route| route.readers.iter().copied())
    }

    /// Require exactly one successful report from each configured reader, including
    /// idle readers. The caller must collect reports from the same run.
    ///
    /// Check for unexpected readers, duplicates, missing reports and failed
    /// verification in that order. The lowest reader ID breaks ties so arrival
    /// order cannot change the reported error.
    pub fn verify_reader_reports(
        &self,
        reports: &[ReaderReport],
    ) -> Result<(), ParticipationError> {
        let unexpected = reports
            .iter()
            .map(ReaderReport::reader_id)
            .filter(|&id| !self.readers().any(|reader| reader == id))
            .min();
        if let Some(reader) = unexpected {
            return Err(ParticipationError::UnexpectedReader(reader));
        }

        let count = |id| {
            reports
                .iter()
                .filter(|report| report.reader_id() == id)
                .count()
        };
        if let Some(reader) = self.readers().filter(|&id| count(id) > 1).min() {
            return Err(ParticipationError::DuplicateReport(reader));
        }
        if let Some(reader) = self.readers().filter(|&id| count(id) == 0).min() {
            return Err(ParticipationError::MissingReport(reader));
        }

        let failures = reports.iter().filter_map(|report| {
            let error = report.outcome().err()?;
            Some((report.reader_id(), error))
        });
        if let Some((reader, error)) = failures.min_by_key(|&(reader, _)| reader) {
            return Err(ParticipationError::ReaderFailed { reader, error });
        }
        Ok(())
    }

    /// Check one reader against an independent traversal of this workload.
    pub fn verifier(
        &self,
        reader: ClientId,
    ) -> Result<ReaderVerifier<impl Iterator<Item = ScheduledEvent>>, VerificationError> {
        ReaderVerifier::new(self.workload(), self.topology, reader, self.mode)
    }
}

/// Why the collected reader reports fail the run's participation requirements.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ParticipationError {
    #[error("received a report from unexpected reader {0}")]
    UnexpectedReader(ClientId),
    #[error("received multiple reports from reader {0}")]
    DuplicateReport(ClientId),
    #[error("missing report from reader {0}")]
    MissingReport(ClientId),
    #[error("reader {reader} failed verification: {error}")]
    ReaderFailed {
        reader: ClientId,
        #[source]
        error: VerificationError,
    },
}

// Keep this trait inside the private module. RunSpec relies on messages()
// covering every route that workload() can emit.
pub trait WorkloadSource {
    fn messages(&self) -> impl Iterator<Item = MessageSpec>;
    fn workload(&self) -> Workload<impl Iterator<Item = ScheduledEvent>>;
}

impl WorkloadSource for Schedule<'_> {
    fn messages(&self) -> impl Iterator<Item = MessageSpec> {
        self.pattern.iter().copied()
    }

    fn workload(&self) -> Workload<impl Iterator<Item = ScheduledEvent>> {
        Schedule::workload(self)
    }
}

impl WorkloadSource for Replay<'_> {
    fn messages(&self) -> impl Iterator<Item = MessageSpec> {
        self.trace.iter().map(|entry| entry.message)
    }

    fn workload(&self) -> Workload<impl Iterator<Item = ScheduledEvent>> {
        Replay::workload(self)
    }
}
