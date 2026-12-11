//! Crash-resumable transfer and verification of immutable Cassandra snapshot archives.

use std::{fs::File, io, path::Path};

use anyhow::{Context, Result, ensure};
pub use resplix_backup_relay::{BackupIdentity, Config as RelayConfig};
use resplix_backup_relay::{RestoreFile, relay_backup};

/// Compute the length and BLAKE3 identity of an immutable SSTable snapshot archive.
pub fn fingerprint_snapshot(path: &Path) -> Result<BackupIdentity> {
    let mut file = File::open(path).context("open snapshot archive")?;
    ensure!(
        file.metadata()?.is_file(),
        "snapshot archive must be a regular file"
    );
    let mut digest = blake3::Hasher::new();
    let bytes = io::copy(&mut file, &mut digest)?;
    Ok(BackupIdentity {
        bytes,
        blake3: *digest.finalize().as_bytes(),
    })
}

/// Verify a restore artifact against the identity recorded before transfer.
pub fn verify_snapshot(path: &Path, expected: BackupIdentity) -> Result<()> {
    ensure!(
        fingerprint_snapshot(path)? == expected,
        "snapshot length or BLAKE3 digest differs"
    );
    Ok(())
}

/// Relay an immutable SSTable snapshot archive into a private restore file.
///
/// Keep the source, output and dedicated state directories in place across retries.
/// The output may contain a partial archive until this function returns successfully.
pub fn transfer_snapshot(
    source: &Path,
    output: &Path,
    state_dir: &Path,
    destination_state_dir: &Path,
    config: RelayConfig,
) -> Result<BackupIdentity> {
    // Reject aliases even if a caller is reusing a destination from a different job.
    let output_name = output.file_name().context("output requires a filename")?;
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()
        .context("resolve restore directory")?;
    let output = parent.join(output_name);
    let source = source.canonicalize().context("resolve snapshot archive")?;
    ensure!(source.is_file(), "snapshot archive must be a regular file");
    ensure!(source != output, "snapshot source and output must differ");
    let mut sink = RestoreFile::open(&output)?;
    Ok(relay_backup(
        &source,
        state_dir,
        destination_state_dir,
        config,
        &mut sink,
    )?)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn transfer_and_verify_are_repeatable_and_detect_corruption() -> Result<()> {
        let root = tempfile::tempdir()?;
        let source = root.path().join("snapshot.tar");
        let output = root.path().join("restore.tar");
        let data: Vec<u8> = (0..32_768).map(|index| (index % 251) as u8).collect();
        fs::write(&source, &data)?;
        let config = RelayConfig {
            chunk_bytes: 4_096,
            relay_bytes: 9_000,
            destination_bytes: 9_000,
            minimum_free_bytes: 0,
        };
        let transfer = || {
            transfer_snapshot(
                &source,
                &output,
                &root.path().join("relay"),
                &root.path().join("destination"),
                config,
            )
        };
        let expected = fingerprint_snapshot(&source)?;
        assert_eq!(transfer()?, expected);
        assert_eq!(transfer()?, expected);
        verify_snapshot(&output, expected)?;
        let mut changed = data;
        changed[0] ^= 1;
        fs::write(&output, changed)?;
        assert!(verify_snapshot(&output, expected).is_err());
        Ok(())
    }
}
