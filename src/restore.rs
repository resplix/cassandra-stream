use std::{
    fs::{self, File},
    io,
    path::Path,
};

use anyhow::{Context, Result, ensure};
use resplix_backup_relay::{BackupIdentity, Config, RestoreFile, relay_backup};

/// Relay an immutable snapshot archive into a verified, private staging tree.
/// Cassandra imports the resulting SSTables with its native import operation.
pub fn restore_archive(
    source: &Path,
    target_dir: &Path,
    relay_dir: &Path,
    destination_dir: &Path,
    config: Config,
) -> Result<BackupIdentity> {
    ensure!(source.is_file(), "source archive must be a regular file");
    match fs::symlink_metadata(target_dir) {
        Ok(_) => anyhow::bail!("restore target already exists"),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let parent = target_dir.parent().unwrap_or(Path::new("."));
    ensure!(parent.is_dir(), "restore target parent must exist");
    let name = target_dir
        .file_name()
        .context("restore target must have a directory name")?
        .to_string_lossy();
    let archive_path = parent.join(format!(".{name}.resplix-restore.partial.tar"));

    let mut sink = RestoreFile::open(&archive_path)?;
    let identity = relay_backup(
        source,
        relay_dir,
        destination_dir,
        config,
        &mut sink,
    )?;
    drop(sink);

    let staging = tempfile::Builder::new()
        .prefix(".resplix-restore-")
        .tempdir_in(parent)
        .context("create private restore staging directory")?;
    tar::Archive::new(File::open(&archive_path)?)
        .unpack(staging.path())
        .context("unpack verified snapshot archive")?;
    ensure!(
        staging.path().join("snapshot.json").is_file()
            && staging.path().join("volumes").is_dir(),
        "archive does not contain a Cassandra snapshot layout"
    );
    sync_tree(staging.path())?;
    fs::rename(staging.path(), target_dir).context("publish restored SSTable tree")?;
    File::open(parent)?.sync_all()?;
    fs::remove_file(&archive_path).context("remove verified temporary archive")?;
    File::open(parent)?.sync_all()?;
    Ok(identity)
}

fn sync_tree(path: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_dir() {
        for entry in fs::read_dir(path)? {
            sync_tree(&entry?.path())?;
        }
        File::open(path)?.sync_all()?;
    } else if metadata.file_type().is_file() {
        File::open(path)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn relay_restores_snapshot_layout_and_verifies_archive() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("snapshot.tar");
        let mut builder = tar::Builder::new(File::create(&source).unwrap());
        for (name, payload) in [
            ("snapshot.json", b"{}".as_slice()),
            ("volumes/0/keyspace/table/Data.db", b"sstable".as_slice()),
        ] {
            let mut header = tar::Header::new_gnu();
            header.set_size(payload.len() as u64);
            header.set_mode(0o600);
            header.set_cksum();
            builder.append_data(&mut header, name, Cursor::new(payload)).unwrap();
        }
        builder.finish().unwrap();

        let target = root.path().join("restored-snapshot");
        let config = Config {
            chunk_bytes: 1024,
            relay_bytes: 8192,
            destination_bytes: 8192,
            minimum_free_bytes: 0,
        };
        let result = restore_archive(
            &source,
            &target,
            &root.path().join("relay"),
            &root.path().join("destination"),
            config,
        )
        .unwrap();

        assert!(result.bytes > 9);
        assert_eq!(fs::read(target.join("volumes/0/keyspace/table/Data.db")).unwrap(), b"sstable");
    }
}
