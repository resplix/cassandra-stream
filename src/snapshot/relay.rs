use std::{
    fs::{self, File},
    io::{self, Cursor, Read, Write},
    path::Path,
    sync::mpsc::{Receiver, SyncSender, sync_channel},
    thread::{self, JoinHandle},
};

use anyhow::{Context, Result, ensure};
use resplix_backup_relay::{
    BackupIdentity, BackupSource, Config, RestoreFile, fingerprint, relay_from_source,
};

use super::{LocalSnapshot, write_archive};

/// A deterministic TAR representation of a retained node-local snapshot.
pub struct SnapshotArchive<'a>(pub &'a LocalSnapshot);

impl BackupSource for SnapshotArchive<'_> {
    fn identity(&self) -> io::Result<BackupIdentity> {
        fingerprint(self.open_at(0)?)
    }

    fn open_at(&self, offset: u64) -> io::Result<Box<dyn Read + '_>> {
        let inventory = self.0.inventory().map_err(io::Error::other)?;
        let snapshot = self.0.clone();
        let (sender, receiver) = sync_channel(1);
        let worker = thread::spawn(move || {
            if let Err(error) = write_archive(&snapshot, inventory, PipeWriter(&sender)) {
                let _ = sender.send(Err(io::Error::other(error)));
            }
        });
        let mut reader = PipeReader {
            receiver: Some(receiver),
            worker: Some(worker),
            buffer: Cursor::new(Vec::new()),
        };
        if io::copy(&mut (&mut reader).take(offset), &mut io::sink())? != offset {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "snapshot offset exceeds archive length",
            ));
        }
        Ok(Box::new(reader))
    }
}

type PipeMessage = io::Result<Vec<u8>>;

struct PipeWriter<'a>(&'a SyncSender<PipeMessage>);

impl Write for PipeWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let length = bytes.len().min(64 * 1024);
        self.0
            .send(Ok(bytes[..length].to_vec()))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "snapshot reader closed"))?;
        Ok(length)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct PipeReader {
    receiver: Option<Receiver<PipeMessage>>,
    worker: Option<JoinHandle<()>>,
    buffer: Cursor<Vec<u8>>,
}

impl PipeReader {
    fn stop(&mut self) -> io::Result<()> {
        drop(self.receiver.take());
        if let Some(worker) = self.worker.take() {
            worker
                .join()
                .map_err(|_| io::Error::other("snapshot archive worker panicked"))?;
        }
        Ok(())
    }
}

impl Read for PipeReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        loop {
            let read = self.buffer.read(output)?;
            if read != 0 {
                return Ok(read);
            }
            match self
                .receiver
                .as_ref()
                .and_then(|receiver| receiver.recv().ok())
            {
                Some(message) => self.buffer = Cursor::new(message?),
                None => {
                    self.stop()?;
                    return Ok(0);
                }
            }
        }
    }
}

impl Drop for PipeReader {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

/// Stream a retained SSTable snapshot into bounded WAL spools and atomically
/// publish the recovered TAR at the destination. Preserve paths across retries.
pub fn relay_snapshot(
    snapshot: &LocalSnapshot,
    output: &Path,
    state_dir: &Path,
    destination_state_dir: &Path,
    config: Config,
) -> Result<BackupIdentity> {
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()?;
    ensure!(
        snapshot
            .directories()
            .iter()
            .all(|directory| !parent.starts_with(directory)),
        "archive output must be outside the Cassandra snapshot directories"
    );
    let output_name = output.file_name().context("output requires a filename")?;
    let output = parent.join(output_name);
    let mut partial_name = output_name.to_os_string();
    partial_name.push(".cassandra-stream.partial");
    let partial = parent.join(partial_name);
    let source = SnapshotArchive(snapshot);
    match output.symlink_metadata() {
        Ok(metadata) => {
            ensure!(metadata.is_file(), "archive output must be a regular file");
            let identity = source.identity()?;
            crate::verify_snapshot(&output, identity).context("existing archive output differs")?;
            if partial.exists() {
                fs::remove_file(&partial)?;
            }
            #[cfg(unix)]
            File::open(&parent)?.sync_all()?;
            return Ok(identity);
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error).context("inspect archive output"),
    }

    let mut sink = RestoreFile::open(&partial)?;
    let identity = relay_from_source(&source, state_dir, destination_state_dir, config, &mut sink)?;
    drop(sink);
    fs::hard_link(&partial, &output).context("publish verified snapshot archive")?;
    #[cfg(unix)]
    File::open(&parent)?.sync_all()?;
    fs::remove_file(&partial)?;
    Ok(identity)
}
