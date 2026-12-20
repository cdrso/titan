mod calibration;

use clap::Parser;
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use titan_node::{Deployment, DeploymentError, Direction, NodeId, Topology};

// we want to keep this bounded, this is an arbitrary v0 value
const MAX_MANIFEST_BYTES: u64 = 64 * 1024;

/// Inspect Titan configurations and measure the benchmark harness.
#[derive(Parser)]
enum Cli {
    /// Measure local benchmark costs and scheduling lag without a transport.
    ///
    /// Use a release build. A single thread publishes and verifies each event.
    /// Both runs must meet the lag budget. Sending may overrun the nominal
    /// duration by at most 0.1%. A failed check or an injected stall makes
    /// the experiment ineligible (exit 2). Missing user-space counters leave
    /// the timing verdict intact. Read calibration.json in the output directory
    /// once the experiment completes.
    Calibrate(calibration::Options),
    /// Validate the topology and report one node's deployment without opening sockets.
    Validate {
        /// Path to the shared TOML manifest (up to 64 KiB).
        #[arg(long)]
        manifest: PathBuf,
        /// Local node ID from the manifest.
        #[arg(long)]
        node: NodeId,
    },
}

#[derive(Debug, thiserror::Error)]
enum ValidationError {
    #[error("cannot read manifest: {0}")]
    Read(#[from] io::Error),
    #[error("manifest exceeds the 64 KiB limit")]
    TooLarge,
    #[error("invalid manifest: {0}")]
    Invalid(#[from] toml::de::Error),
    #[error(transparent)]
    Deployment(#[from] DeploymentError),
}

fn read_manifest(reader: impl Read) -> Result<Topology, ValidationError> {
    // One extra byte distinguishes an exact fit from a truncated manifest.
    let mut bytes = Vec::new();
    reader
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_MANIFEST_BYTES {
        return Err(ValidationError::TooLarge);
    }
    Ok(toml::from_slice(&bytes)?)
}

fn validate(manifest: &Path, node: NodeId) -> Result<Deployment, ValidationError> {
    let topology = read_manifest(File::open(manifest)?)?;
    Ok(Deployment::new(topology, node)?)
}

fn write_report(mut out: impl Write, deployment: &Deployment) -> io::Result<()> {
    let local = deployment.local();
    writeln!(out, "Node {} at {}", local.id, local.addr)?;
    writeln!(out, "Egress             {} Mbps", local.egress_mbps.get())?;
    writeln!(
        out,
        "Transport buffers  {} bytes",
        deployment.memory_bytes()
    )?;
    writeln!(out, "\nRoutes")?;
    for route in deployment.routes() {
        let descriptor = route.descriptor();
        let direction = match route.direction() {
            Direction::Sender => "sender",
            Direction::Receiver => "receiver",
        };
        writeln!(
            out,
            "  {}  {}  {}  peer {}",
            descriptor.id,
            descriptor.topic.as_str(),
            direction,
            route.peer()
        )?;
    }
    Ok(())
}

fn validate_command(manifest: PathBuf, node: NodeId) -> ExitCode {
    let deployment = match validate(&manifest, node) {
        Ok(deployment) => deployment,
        Err(error) => {
            eprintln!("{}: {error}", manifest.display());
            return ExitCode::FAILURE;
        }
    };
    if let Err(error) = write_report(io::stdout().lock(), &deployment) {
        eprintln!("cannot write deployment report: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn main() -> ExitCode {
    match Cli::parse() {
        Cli::Validate { manifest, node } => validate_command(manifest, node),
        Cli::Calibrate(options) => match calibration::run(options) {
            Ok(true) => ExitCode::SUCCESS,
            Ok(false) => ExitCode::from(2),
            Err(error) => {
                eprintln!("calibration failed: {error}");
                ExitCode::FAILURE
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_exactly_64_kib_when_reading_a_valid_manifest_then_it_is_accepted() {
        let mut input = include_bytes!("../../../lab.toml").to_vec();
        input.resize(65_536, b' ');

        let topology = read_manifest(input.as_slice()).unwrap();

        assert_eq!(topology.routes().len(), 2);
    }

    #[test]
    fn given_an_oversized_manifest_when_reading_then_only_one_extra_byte_is_consumed() {
        for size in [65_537, 65_538] {
            let input = vec![b' '; size];
            let mut reader = input.as_slice();

            let error = read_manifest(&mut reader).unwrap_err();

            assert!(matches!(error, ValidationError::TooLarge));
            assert_eq!(reader.len(), size - 65_537);
        }
    }

    #[test]
    fn given_malformed_toml_when_reading_then_the_parser_error_is_preserved() {
        let input = b"format_version =";

        let error = read_manifest(input.as_slice()).unwrap_err();

        assert!(matches!(error, ValidationError::Invalid(_)));
    }
}
