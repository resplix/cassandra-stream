use std::path::PathBuf;

use anyhow::{Context, Result};
use cassandra_stream::{
    BackupIdentity, RelayConfig, fingerprint_snapshot,
    snapshot::{SnapshotSpec, archive_snapshot, discover_snapshot, relay_snapshot, take_snapshot},
    transfer_snapshot, verify_snapshot,
};
use clap::{Parser, Subcommand, ValueEnum};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum BackupMode {
    Archive,
    Relay,
}

#[derive(Subcommand)]
enum Command {
    /// Take a node-local table snapshot and publish it as a TAR archive.
    Backup {
        #[arg(long)]
        keyspace: String,
        #[arg(long)]
        table: String,
        #[arg(long)]
        tag: String,
        /// Repeat for every Cassandra data directory on this node.
        #[arg(long = "data-dir", required = true)]
        data_dirs: Vec<PathBuf>,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value = "nodetool")]
        nodetool: PathBuf,
        #[arg(long, value_enum, default_value = "archive")]
        mode: BackupMode,
        #[arg(
            long,
            required_if_eq("mode", "relay"),
            requires = "destination_state_dir"
        )]
        state_dir: Option<PathBuf>,
        #[arg(long, required_if_eq("mode", "relay"), requires = "state_dir")]
        destination_state_dir: Option<PathBuf>,
        #[arg(long)]
        chunk_bytes: Option<u32>,
        #[arg(long)]
        relay_max_bytes: Option<u64>,
        #[arg(long)]
        destination_max_bytes: Option<u64>,
        /// Archive a retained snapshot with this tag.
        #[arg(long)]
        existing_snapshot: bool,
    },
    /// Transfer an immutable snapshot archive into a verified restore file.
    SnapshotTransfer {
        #[arg(long)]
        source: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        destination_state_dir: PathBuf,
        #[arg(long)]
        chunk_bytes: Option<u32>,
        #[arg(long)]
        relay_max_bytes: Option<u64>,
        #[arg(long)]
        destination_max_bytes: Option<u64>,
    },
    /// Print or verify the length and BLAKE3 identity of a snapshot archive.
    VerifySnapshot {
        #[arg(long)]
        source: PathBuf,
        #[arg(long, requires = "blake3")]
        bytes: Option<u64>,
        #[arg(long, requires = "bytes")]
        blake3: Option<String>,
    },
}

fn main() -> Result<()> {
    let identity = match Cli::parse().command {
        Command::Backup {
            keyspace,
            table,
            tag,
            data_dirs,
            output,
            nodetool,
            mode,
            state_dir,
            destination_state_dir,
            chunk_bytes,
            relay_max_bytes,
            destination_max_bytes,
            existing_snapshot,
        } => {
            let spec = SnapshotSpec::new(keyspace, table, tag)?;
            if !existing_snapshot {
                take_snapshot(&nodetool, &spec)?;
            }
            let snapshot = discover_snapshot(&spec, &data_dirs)?;
            match mode {
                BackupMode::Archive => archive_snapshot(&snapshot, &output)?,
                BackupMode::Relay => relay_snapshot(
                    &snapshot,
                    &output,
                    &state_dir.context("relay needs --state-dir")?,
                    &destination_state_dir.context("relay needs --destination-state-dir")?,
                    relay_config(chunk_bytes, relay_max_bytes, destination_max_bytes),
                )?,
            }
        }
        Command::SnapshotTransfer {
            source,
            output,
            state_dir,
            destination_state_dir,
            chunk_bytes,
            relay_max_bytes,
            destination_max_bytes,
        } => transfer_snapshot(
            &source,
            &output,
            &state_dir,
            &destination_state_dir,
            relay_config(chunk_bytes, relay_max_bytes, destination_max_bytes),
        )?,
        Command::VerifySnapshot {
            source,
            bytes,
            blake3,
        } => {
            if let Some((bytes, blake3)) = bytes.zip(blake3) {
                let mut digest = [0; 32];
                hex::decode_to_slice(blake3, &mut digest)
                    .context("BLAKE3 requires 64 hexadecimal digits")?;
                let expected = BackupIdentity {
                    bytes,
                    blake3: digest,
                };
                verify_snapshot(&source, expected)?;
                expected
            } else {
                fingerprint_snapshot(&source)?
            }
        }
    };
    println!(
        "{}",
        serde_json::json!({"bytes": identity.bytes, "blake3": hex::encode(identity.blake3)})
    );
    Ok(())
}

fn relay_config(
    chunk_bytes: Option<u32>,
    relay_max_bytes: Option<u64>,
    destination_max_bytes: Option<u64>,
) -> RelayConfig {
    let defaults = RelayConfig::default();
    RelayConfig {
        chunk_bytes: chunk_bytes.unwrap_or(defaults.chunk_bytes),
        relay_bytes: relay_max_bytes.unwrap_or(defaults.relay_bytes),
        destination_bytes: destination_max_bytes.unwrap_or(defaults.destination_bytes),
        ..defaults
    }
}
