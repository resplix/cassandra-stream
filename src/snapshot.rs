//! Discover, request, and archive immutable Cassandra 5.0 node-local snapshots.

use std::{
    collections::BTreeSet,
    fs::{self, File},
    io,
    path::{Component, Path, PathBuf},
    process::Command,
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

use crate::{BackupIdentity, fingerprint_snapshot};

mod relay;
pub use relay::{SnapshotArchive, relay_snapshot};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SnapshotSpec {
    keyspace: String,
    table: String,
    tag: String,
}

impl SnapshotSpec {
    /// Construct a snapshot request for a regular CQL keyspace and table name.
    pub fn new(
        keyspace: impl Into<String>,
        table: impl Into<String>,
        tag: impl Into<String>,
    ) -> Result<Self> {
        let spec = Self {
            keyspace: keyspace.into(),
            table: table.into(),
            tag: tag.into(),
        };
        for name in [&spec.keyspace, &spec.table] {
            ensure!(
                !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                "keyspace and table names must contain ASCII letters, digits, or underscores"
            );
        }
        ensure!(
            spec.tag
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
                && spec
                    .tag
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')),
            "tag must start with a letter or digit and contain only letters, digits, underscores, dashes, or dots"
        );
        Ok(spec)
    }

    pub fn keyspace(&self) -> &str {
        &self.keyspace
    }
    pub fn table(&self) -> &str {
        &self.table
    }
    pub fn tag(&self) -> &str {
        &self.tag
    }
}

/// Ask the node reachable by the supplied Cassandra nodetool to flush and snapshot the table.
/// A caller with a different control mechanism can call `discover_snapshot` directly.
pub fn take_snapshot(nodetool: &Path, spec: &SnapshotSpec) -> Result<()> {
    let result = Command::new(nodetool)
        .args([
            "snapshot",
            "-t",
            spec.tag(),
            "-cf",
            spec.table(),
            "--",
            spec.keyspace(),
        ])
        .output()
        .with_context(|| format!("run {}", nodetool.display()))?;
    ensure!(
        result.status.success(),
        "nodetool snapshot failed ({}): {}{}",
        result.status,
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    Ok(())
}

#[derive(Debug, Clone, Serialize)]
pub struct LocalSnapshot {
    spec: SnapshotSpec,
    table_id: String,
    directories: Vec<PathBuf>,
}

impl LocalSnapshot {
    pub fn spec(&self) -> &SnapshotSpec {
        &self.spec
    }
    pub fn table_id(&self) -> &str {
        &self.table_id
    }
    pub fn directories(&self) -> &[PathBuf] {
        &self.directories
    }
}

/// Find a tagged snapshot across all configured data roots of one node.
/// Each data root is the directory containing keyspace directories.
pub fn discover_snapshot(spec: &SnapshotSpec, data_roots: &[PathBuf]) -> Result<LocalSnapshot> {
    ensure!(
        !data_roots.is_empty(),
        "provide at least one Cassandra data root"
    );
    let prefix = format!("{}-", spec.table());
    let mut table_id = None;
    let mut directories = BTreeSet::new();
    for root in data_roots {
        ensure!(
            root.is_dir(),
            "Cassandra data root {} is unavailable",
            root.display()
        );
        let keyspace = root.join(spec.keyspace());
        let entries = match fs::read_dir(&keyspace) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(error).with_context(|| format!("read {}", keyspace.display()));
            }
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let Some(id) = name.to_str().and_then(|name| name.strip_prefix(&prefix)) else {
                continue;
            };
            if id.len() != 32
                || !id.bytes().all(|b| b.is_ascii_hexdigit())
                || !entry.file_type()?.is_dir()
            {
                continue;
            }
            let path = entry.path().join("snapshots").join(spec.tag());
            match path.symlink_metadata() {
                Ok(meta) => ensure!(
                    meta.is_dir(),
                    "{} must be a snapshot directory",
                    path.display()
                ),
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(error).with_context(|| format!("inspect {}", path.display()));
                }
            }
            ensure!(
                table_id.as_deref().is_none_or(|known| known == id),
                "tag {} matches multiple IDs for {}.{}",
                spec.tag(),
                spec.keyspace(),
                spec.table()
            );
            table_id = Some(id.to_owned());
            directories.insert(path.canonicalize()?);
        }
    }
    let snapshot = LocalSnapshot {
        spec: spec.clone(),
        table_id: table_id.with_context(|| {
            format!(
                "snapshot {} for {}.{} was not found",
                spec.tag(),
                spec.keyspace(),
                spec.table()
            )
        })?,
        directories: directories.into_iter().collect(),
    };
    snapshot.inventory()?;
    Ok(snapshot)
}

#[derive(Deserialize)]
struct CassandraManifest {
    files: Vec<PathBuf>,
}

#[derive(Serialize)]
struct ArchiveManifest<'a> {
    format_version: u8,
    spec: &'a SnapshotSpec,
    table_id: &'a str,
    volumes: Vec<String>,
}

impl LocalSnapshot {
    fn inventory(&self) -> Result<Vec<Vec<PathBuf>>> {
        let mut expected_data = BTreeSet::new();
        let mut actual_data = BTreeSet::new();
        let mut volumes = Vec::new();
        for directory in &self.directories {
            let mut volume_manifest = false;
            let mut volume_schema = false;
            let mut files = Vec::new();
            collect_files(directory, Path::new(""), &mut files)?;
            files.sort();
            for relative in &files {
                if relative == Path::new("manifest.json") {
                    let path = directory.join(relative);
                    let manifest: CassandraManifest = serde_json::from_reader(File::open(&path)?)
                        .with_context(|| {
                        format!("read Cassandra manifest {}", path.display())
                    })?;
                    for file in manifest.files {
                        ensure!(
                            !file.as_os_str().is_empty()
                                && file.components().all(|c| matches!(c, Component::Normal(_))),
                            "unsafe Cassandra manifest path {}",
                            file.display()
                        );
                        expected_data.insert(file);
                    }
                    volume_manifest = true;
                } else if relative == Path::new("schema.cql") {
                    volume_schema = true;
                }
                if let Some(stem) = relative
                    .file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.strip_suffix("-Data.db"))
                {
                    ensure!(
                        actual_data.insert(relative.clone()),
                        "duplicate SSTable component {}",
                        relative.display()
                    );
                    let toc = relative.with_file_name(format!("{stem}-TOC.txt"));
                    let toc_path = directory.join(&toc);
                    ensure!(
                        files.binary_search(&toc).is_ok(),
                        "SSTable is missing {}",
                        toc_path.display()
                    );
                    for component in fs::read_to_string(&toc_path)?
                        .lines()
                        .filter(|line| !line.is_empty())
                    {
                        ensure!(
                            Path::new(component)
                                .file_name()
                                .is_some_and(|name| name == component),
                            "invalid SSTable component name {component:?}"
                        );
                        let component_path = relative.with_file_name(format!("{stem}-{component}"));
                        ensure!(
                            files.binary_search(&component_path).is_ok(),
                            "SSTable is missing {}",
                            directory.join(component_path).display()
                        );
                    }
                }
            }
            ensure!(
                volume_manifest && volume_schema,
                "snapshot directory {} is missing Cassandra manifest.json or schema.cql",
                directory.display()
            );
            volumes.push(files);
        }
        ensure!(
            expected_data == actual_data,
            "SSTable data files do not match the Cassandra snapshot manifest"
        );
        Ok(volumes)
    }
}

fn collect_files(root: &Path, relative: &Path, files: &mut Vec<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(root.join(relative))? {
        let entry = entry?;
        let path = relative.join(entry.file_name());
        let kind = entry.file_type()?;
        if kind.is_dir() {
            collect_files(root, &path, files)?;
        } else {
            ensure!(
                kind.is_file(),
                "snapshot contains a non-regular file {}",
                entry.path().display()
            );
            files.push(path);
        }
    }
    Ok(())
}

/// Publish a verified TAR archive atomically. Existing output is preserved.
/// The archive contains a portable manifest and one subtree per contributing data root.
pub fn archive_snapshot(snapshot: &LocalSnapshot, output: &Path) -> Result<BackupIdentity> {
    let inventory = snapshot.inventory()?;
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()?;
    ensure!(
        snapshot
            .directories
            .iter()
            .all(|directory| !parent.starts_with(directory)),
        "archive output must be outside the Cassandra snapshot directories"
    );
    let mut temporary = NamedTempFile::new_in(&parent)?;
    write_archive(snapshot, inventory, temporary.as_file_mut())?;
    temporary.as_file().sync_all()?;
    let identity = fingerprint_snapshot(temporary.path())?;
    temporary
        .persist_noclobber(output)
        .context("publish snapshot archive")?;
    #[cfg(unix)]
    File::open(parent)?.sync_all()?;
    Ok(identity)
}

fn write_archive(
    snapshot: &LocalSnapshot,
    inventory: Vec<Vec<PathBuf>>,
    output: impl io::Write,
) -> Result<()> {
    let volumes: Vec<_> = (0..snapshot.directories.len())
        .map(|index| {
            format!(
                "volumes/{index}/{}/{}",
                snapshot.spec.keyspace(),
                snapshot.spec.table()
            )
        })
        .collect();
    let mut archive = tar::Builder::new(output);
    archive.mode(tar::HeaderMode::Deterministic);
    let manifest = serde_json::to_vec_pretty(&ArchiveManifest {
        format_version: 1,
        spec: snapshot.spec(),
        table_id: snapshot.table_id(),
        volumes: volumes.clone(),
    })?;
    let mut header = tar::Header::new_ustar();
    header.set_mode(0o644);
    header.set_size(manifest.len() as u64);
    header.set_cksum();
    archive.append_data(&mut header, "snapshot.json", manifest.as_slice())?;
    for ((directory, files), volume) in snapshot.directories.iter().zip(inventory).zip(volumes) {
        for file in files {
            let path = directory.join(&file);
            let mut input = File::open(&path)
                .with_context(|| format!("open snapshot component {}", path.display()))?;
            archive.append_file(Path::new(&volume).join(file), &mut input)?;
        }
    }
    archive.finish()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn volume(root: &Path, generation: u8) -> Result<PathBuf> {
        let dir = root.join("ks/table-1234567890abcdef1234567890abcdef/snapshots/nightly");
        fs::create_dir_all(&dir)?;
        fs::write(
            dir.join("schema.cql"),
            "CREATE TABLE ks.table (k int PRIMARY KEY);",
        )?;
        fs::write(
            dir.join("manifest.json"),
            r#"{"files":["nb-1-big-Data.db","nb-2-big-Data.db"]}"#,
        )?;
        fs::write(dir.join(format!("nb-{generation}-big-Data.db")), b"sample")?;
        fs::write(dir.join(format!("nb-{generation}-big-Index.db")), b"sample")?;
        fs::write(
            dir.join(format!("nb-{generation}-big-TOC.txt")),
            "Data.db\nIndex.db\nTOC.txt\n",
        )?;
        Ok(dir)
    }

    #[test]
    fn archives_every_volume_and_keeps_existing_output() -> Result<()> {
        let root = tempfile::tempdir()?;
        let roots = [root.path().join("disk1"), root.path().join("disk2")];
        volume(&roots[0], 1)?;
        let second = volume(&roots[1], 2)?;
        let spec = SnapshotSpec::new("ks", "table", "nightly")?;
        assert!(discover_snapshot(&spec, &roots[..1]).is_err());
        let snapshot = discover_snapshot(&spec, &roots)?;
        assert_eq!(snapshot.directories().len(), 2);

        let output = root.path().join("snapshot.tar");
        let identity = archive_snapshot(&snapshot, &output)?;
        let mut archive = tar::Archive::new(File::open(&output)?);
        let entries = archive
            .entries()?
            .map(|entry| Ok(entry?.path()?.into_owned()))
            .collect::<io::Result<BTreeSet<_>>>()?;
        assert!(entries.contains(Path::new("snapshot.json")));
        assert!(entries.contains(Path::new("volumes/0/ks/table/nb-1-big-Data.db")));
        assert!(entries.contains(Path::new("volumes/1/ks/table/nb-2-big-Data.db")));
        assert!(archive_snapshot(&snapshot, &output).is_err());
        crate::verify_snapshot(&output, identity)?;

        fs::remove_file(second.join("nb-2-big-Index.db"))?;
        assert!(discover_snapshot(&spec, &roots).is_err());
        assert!(archive_snapshot(&snapshot, &root.path().join("incomplete.tar")).is_err());
        assert!(!root.path().join("incomplete.tar").exists());
        Ok(())
    }
}
