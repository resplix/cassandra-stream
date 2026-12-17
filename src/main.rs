use std::{
    fs::File,
    io::{self, Read, Write},
    path::PathBuf,
};

use anyhow::{Context, Result};
use cassandra_stream::{
    BackupIdentity, RelayConfig, dataset, fingerprint_snapshot,
    seeder::{DatasetProfile, parse_byte_size, render_seed_cql_for_bytes},
    snapshot::{SnapshotSpec, archive_snapshot, discover_snapshot, relay_snapshot, take_snapshot},
    transfer_snapshot, verify_snapshot,
};
use clap::{Parser, Subcommand, ValueEnum};

mod restore;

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
    /// Take a node-local table snapshot and publish it in archive or bounded relay mode.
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
            long = "spool-dir",
            alias = "state-dir",
            required_if_eq("mode", "relay"),
            requires = "destination_state_dir"
        )]
        state_dir: Option<PathBuf>,
        #[arg(
            long = "dest-spool-dir",
            alias = "destination-state-dir",
            required_if_eq("mode", "relay"),
            requires = "state_dir"
        )]
        destination_state_dir: Option<PathBuf>,
        #[arg(long)]
        chunk_bytes: Option<u32>,
        #[arg(long = "spool-max-bytes", alias = "relay-max-bytes")]
        relay_max_bytes: Option<u64>,
        #[arg(long = "dest-spool-max-bytes", alias = "destination-max-bytes")]
        destination_max_bytes: Option<u64>,
        #[arg(long = "min-free-bytes", alias = "minimum-free-bytes")]
        minimum_free_bytes: Option<u64>,
        /// Archive a retained snapshot with this tag.
        #[arg(long)]
        existing_snapshot: bool,
    },
    /// Transfer an immutable snapshot archive in archive or bounded relay mode.
    /// Use `--output -` in relay mode to stream verified bytes from `RestoreReader` (`io::Read`) to stdout.
    #[command(alias = "snapshot-transfer")]
    Transfer {
        #[arg(long)]
        source: PathBuf,
        /// Destination file (`-` in relay mode streams via `RestoreReader` to stdout).
        #[arg(long)]
        output: PathBuf,
        #[arg(long, value_enum, default_value = "relay")]
        mode: BackupMode,
        #[arg(long = "spool-dir", alias = "state-dir", required_if_eq("mode", "relay"))]
        state_dir: Option<PathBuf>,
        #[arg(
            long = "dest-spool-dir",
            alias = "destination-state-dir",
            required_if_eq("mode", "relay")
        )]
        destination_state_dir: Option<PathBuf>,
        #[arg(long)]
        chunk_bytes: Option<u32>,
        #[arg(long = "spool-max-bytes", alias = "relay-max-bytes")]
        relay_max_bytes: Option<u64>,
        #[arg(long = "dest-spool-max-bytes", alias = "destination-max-bytes")]
        destination_max_bytes: Option<u64>,
        #[arg(long = "min-free-bytes", alias = "minimum-free-bytes")]
        minimum_free_bytes: Option<u64>,
    },
    /// Restore a physical snapshot through bounded WAL spools into a new private directory.
    Restore {
        #[arg(long)]
        source: PathBuf,
        #[arg(long)]
        target_dir: PathBuf,
        #[arg(long = "spool-dir", alias = "state-dir")]
        state_dir: PathBuf,
        #[arg(long = "dest-spool-dir", alias = "destination-state-dir")]
        destination_state_dir: PathBuf,
        #[arg(long)]
        chunk_bytes: Option<u32>,
        #[arg(long = "spool-max-bytes", alias = "relay-max-bytes")]
        relay_max_bytes: Option<u64>,
        #[arg(long = "dest-spool-max-bytes", alias = "destination-max-bytes")]
        destination_max_bytes: Option<u64>,
        #[arg(long = "min-free-bytes", alias = "minimum-free-bytes")]
        minimum_free_bytes: Option<u64>,
    },
    /// Print or verify the length and BLAKE3 identity of a snapshot archive.
    #[command(alias = "verify-snapshot")]
    Verify {
        #[arg(long)]
        source: PathBuf,
        #[arg(long, requires = "blake3")]
        bytes: Option<u64>,
        #[arg(long, requires = "bytes")]
        blake3: Option<String>,
    },
    /// Emit deterministic CQL DDL and chaotic ledger rows (`--size` targets bytes via UNLOGGED BATCH).
    Seed {
        #[arg(long, default_value = "stream_fixture")]
        keyspace: String,
        #[arg(long, default_value = "resplix_orders")]
        table: String,
        #[arg(long, default_value_t = 42)]
        seed: u64,
        #[arg(long, default_value_t = 256)]
        rows: usize,
        #[arg(
            long,
            help = "Target dataset size (e.g. 4MB, 64MiB, 1GB); overrides --rows with UNLOGGED BATCH CQL"
        )]
        size: Option<String>,
        #[arg(long, default_value = "ledger", help = "Shape profile: ledger|wide|skewed")]
        profile: String,
        #[arg(long)]
        cdc: bool,
    },
    /// Emit deterministic INSERT/UPDATE/DELETE CQL statements to drive CommitLog CDC tests.
    ChaosCdc {
        #[arg(long, default_value = "stream_fixture")]
        keyspace: String,
        #[arg(long, default_value = "resplix_orders")]
        table: String,
        #[arg(long, default_value_t = 256)]
        base_rows: usize,
        #[arg(long, default_value_t = 7)]
        seed: u64,
        #[arg(long, default_value_t = 60)]
        rounds: usize,
    },
}

fn main() -> Result<()> {
    let mut streamed_to_stdout = false;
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
            minimum_free_bytes,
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
                    &state_dir.context("relay needs --spool-dir")?,
                    &destination_state_dir.context("relay needs --dest-spool-dir")?,
                    relay_config(
                        chunk_bytes,
                        relay_max_bytes,
                        destination_max_bytes,
                        minimum_free_bytes,
                    ),
                )?,
            }
        }
        Command::Transfer {
            source,
            output,
            mode,
            state_dir,
            destination_state_dir,
            chunk_bytes,
            relay_max_bytes,
            destination_max_bytes,
            minimum_free_bytes,
        } => match mode {
            BackupMode::Archive => {
                let mut input = File::open(&source).context("open source archive")?;
                anyhow::ensure!(
                    input.metadata()?.is_file(),
                    "source archive must be a regular file"
                );
                let mut out = File::create_new(&output).context("create archive output")?;
                io::copy(&mut input, &mut out)?;
                out.sync_all()?;
                fingerprint_snapshot(&output)?
            }
            BackupMode::Relay => {
                let state_dir = state_dir.context("relay needs --spool-dir")?;
                let destination_state_dir =
                    destination_state_dir.context("relay needs --dest-spool-dir")?;
                let config = relay_config(
                    chunk_bytes,
                    relay_max_bytes,
                    destination_max_bytes,
                    minimum_free_bytes,
                );
                if output.as_os_str() == "-" {
                    streamed_to_stdout = true;
                    stream_to_stdout(&source, &state_dir, &destination_state_dir, config)?
                } else {
                    transfer_snapshot(
                        &source,
                        &output,
                        &state_dir,
                        &destination_state_dir,
                        config,
                    )?
                }
            }
        },
        Command::Restore {
            source,
            target_dir,
            state_dir,
            destination_state_dir,
            chunk_bytes,
            relay_max_bytes,
            destination_max_bytes,
            minimum_free_bytes,
        } => restore::restore_archive(
            &source,
            &target_dir,
            &state_dir,
            &destination_state_dir,
            relay_config(
                chunk_bytes,
                relay_max_bytes,
                destination_max_bytes,
                minimum_free_bytes,
            ),
        )?,
        Command::Verify {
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
        Command::Seed {
            keyspace,
            table,
            seed,
            rows,
            size,
            profile,
            cdc,
        } => {
            if let Some(raw_size) = size {
                let target_bytes = parse_byte_size(&raw_size)?;
                let prof: DatasetProfile = profile.parse()?;
                let (cql, generated_rows, approx_bytes) = render_seed_cql_for_bytes(
                    &keyspace,
                    &table,
                    seed,
                    target_bytes,
                    cdc,
                    prof,
                );
                print!("{cql}");
                eprintln!("seeded_rows={generated_rows} approx_bytes={approx_bytes}");
            } else {
                print!(
                    "{}",
                    dataset::render_seed_cql(&keyspace, &table, seed, rows, cdc)
                );
            }
            return Ok(());
        }
        Command::ChaosCdc {
            keyspace,
            table,
            base_rows,
            seed,
            rounds,
        } => {
            print!(
                "{}",
                dataset::render_cdc_mutations_cql(&keyspace, &table, base_rows, seed, rounds)
            );
            return Ok(());
        }
    };
    if !streamed_to_stdout {
        println!(
            "{}",
            serde_json::json!({"bytes": identity.bytes, "blake3": hex::encode(identity.blake3)})
        );
    }
    Ok(())
}

fn relay_config(
    chunk_bytes: Option<u32>,
    relay_max_bytes: Option<u64>,
    destination_max_bytes: Option<u64>,
    minimum_free_bytes: Option<u64>,
) -> RelayConfig {
    let defaults = RelayConfig::default();
    RelayConfig {
        chunk_bytes: chunk_bytes.unwrap_or(defaults.chunk_bytes),
        relay_bytes: relay_max_bytes.unwrap_or(defaults.relay_bytes),
        destination_bytes: destination_max_bytes.unwrap_or(defaults.destination_bytes),
        minimum_free_bytes: minimum_free_bytes.unwrap_or(defaults.minimum_free_bytes),
    }
}

fn stream_to_stdout(
    source: &std::path::Path,
    relay_dir: &std::path::Path,
    destination_dir: &std::path::Path,
    config: RelayConfig,
) -> Result<BackupIdentity> {
    Ok(resplix_backup_relay::relay_with_reader(
        &resplix_backup_relay::BackupFile(source),
        relay_dir,
        destination_dir,
        config,
        b"stdout-stream",
        |reader| {
            if reader.durable_offset() != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "stdout relay cannot resume from a nonzero checkpoint; pass a file path to --output",
                ));
            }
            reader.confirm_resume()?;
            let mut stdout = io::stdout().lock();
            let mut hasher = blake3::Hasher::new();
            let mut total = 0u64;
            while let Some(chunk) = reader.next_chunk()? {
                let mut buf = vec![0u8; chunk.bytes];
                reader.read_exact(&mut buf)?;
                stdout.write_all(&buf)?;
                stdout.flush()?;
                hasher.update(&buf);
                total += buf.len() as u64;
                reader.acknowledge()?;
            }
            reader.verify(BackupIdentity {
                bytes: total,
                blake3: *hasher.finalize().as_bytes(),
            })
        },
    )?)
}
