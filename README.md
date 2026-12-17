# cassandra-stream

[![Resplix Engine](https://img.shields.io/badge/Resplix-Ecosystem-0A84FF?style=flat-square&logo=data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0id2hpdGUiPjxwYXRoIGQ9Ik0xMiAyTDIgN3YxMGwxMCA1IDEwLTVWN0wxMiAybTggMTQuNWwtOCA0LTgtNHYtOC41bDgtNCA4IDR2OC41eiIvPjwvc3ZnPg==)](https://resplix.com)
[![Cassandra Sibling: cassandra-stream](https://img.shields.io/badge/Cassandra-cassandra--stream-1287B1?style=flat-square&logo=apachecassandra&logoColor=white)](https://github.com/resplix/cassandra-stream)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)
[![Built with Rust](https://img.shields.io/badge/Built%20with-Rust-orange?style=flat-square&logo=rust&logoColor=white)](https://www.rust-lang.org)

> Verifiable Change Data Capture and SSTable snapshot transfer for Apache Cassandra — Murmur3 token-range planning, SSTable extraction, CommitLog CDC tracking, crash-resumable bounded WAL spools, and BLAKE3 integrity verification. Written in Rust.

> **Part of the [Resplix](https://resplix.com) verifiable data ecosystem.**  
> Moving data across Apache Cassandra? Use `cassandra-stream`. Moving data across PostgreSQL, MongoDB, or MySQL? Check out [`pg-stream`](https://github.com/resplix/pg-stream), [`mongo-stream`](https://github.com/resplix/mongo-stream), or [`mysql-stream`](https://github.com/resplix/mysql-stream).

## Rust API and backup CLI

The Rust library exposes two independent building blocks for an external orchestrator:

- `partition::plan_token_ranges` accepts vnode ownership from a complete Murmur3 ring inventory. It returns Cassandra `(start, end]` intervals with their vnode owner. Use `TokenRange::split_evenly` to subdivide a large interval by token width. The caller supplies current topology, chooses replicas for its keyspace, and schedules workers.
- `snapshot::take_snapshot`, `discover_snapshot`, and `archive_snapshot` capture and archive one table on one node. An application can take the snapshot through its own Cassandra administration interface and call discovery and archival directly. Retain the same tag across jobs you coordinate, and keep the node snapshots until all artifacts are verified.

A node-local SSTable snapshot contains the node's physical table files, including replica data. Token ranges are logical work assignments. A multi-node backup needs a separately coordinated consistency boundary.

```sh
cargo build --locked
make test
make e2e
make test-fault
```

On the Cassandra 5.0 node, use a fresh snapshot tag and supply every configured data directory:

```sh
cassandra-stream backup --keyspace "$KEYSPACE" --table "$TABLE" --tag "$TAG" \
  --data-dir /var/lib/cassandra/data --output ./snapshot.tar
```

The CLI runs the installed `nodetool` and reads the node's snapshot files. Pass `--nodetool` to choose its executable path. If the node snapshot already exists, pass `--existing-snapshot` to use that tag. If packaging is interrupted, keep the tagged snapshot and rerun with that option. The CLI publishes the archive only after writing and syncing it. Existing output is preserved.

The default `--mode archive` creates a reusable TAR. To stream directly from retained SSTables with bounded WAL spools and no source TAR, use relay mode:

```sh
cassandra-stream backup --mode relay --keyspace "$KEYSPACE" --table "$TABLE" \
  --tag "$TAG" --data-dir /var/lib/cassandra/data --output ./restore.tar \
  --spool-dir ./relay-spool --dest-spool-dir ./dest-spool
```

After interruption, rerun with `--existing-snapshot` and the same tag, data roots, output, spool paths, and chunk size. Keep the retained SSTables and the private partial destination in place. Restart scans the deterministic stream to validate identity and reopen at the WAL recovery offset. Plan for a complete TAR at the destination, in addition to the bounded spools. Rust callers can use `snapshot::SnapshotArchive` as a replayable source with the shared relay's push or pull destination API (`RestoreReader`).

#### Spool directory roles

`--spool-dir` (legacy alias `--state-dir`) is the **relay WAL spool**: it records chunks read from the retained SSTables or immutable archive and awaits destination handoff. `--dest-spool-dir` (legacy alias `--destination-state-dir`) is the **destination WAL spool**: it records handed-off chunks while they are durably written into the private restore TAR, and its `RESTORE` checkpoint records the confirmed byte offset. Each directory has its own `chunks/` WAL and job binding state. A full destination spool backpressures the relay; when the relay spool fills too, source reads pause.

The `--output` TAR (or its `.cassandra-stream.partial` file during relay mode) is separate from both bounded spools and needs capacity for the complete snapshot. Keep the tagged snapshot or immutable source, spool paths, output path, and chunk size unchanged when resuming. The relay validates the final byte count and BLAKE3 digest. Cassandra then imports the extracted SSTables with `nodetool import`; the reader is not currently wired directly into a live Cassandra import API. `make test-fault` checks relay interruption and byte parity, while `make e2e` also restores the archive into a disposable Cassandra instance and compares rows.

The archive contains `snapshot.json` and a `volumes/INDEX/KEYSPACE/TABLE` subtree for each data directory containing the tagged snapshot. It preserves the Cassandra schema, manifest, and SSTable components for each volume. The final archive can be verified or sent through the bounded, WAL-backed transfer (or streamed to stdout via `--output -` from a fresh checkpoint):

```sh
cassandra-stream verify --source snapshot.tar
cassandra-stream transfer --mode relay --source snapshot.tar \
  --output restore.tar --spool-dir ./relay-spool --dest-spool-dir ./dest-spool
cassandra-stream verify --source restore.tar \
  --bytes "$SOURCE_BYTES" --blake3 "$SOURCE_BLAKE3"
```

Legacy subcommand and flag names (`verify-snapshot`, `snapshot-transfer`, `--state-dir`, `--destination-state-dir`, `--relay-max-bytes`, `--destination-max-bytes`, `--minimum-free-bytes`) remain supported as aliases. Use `--size` and `--profile` with `cassandra-stream seed` to emit deterministic `UNLOGGED BATCH` CQL test datasets, and run `make test-fault` to exercise `fault-harness` proxy injection and mid-relay `SIGKILL` recovery.

Use the length and digest printed for the source archive. To resume a transfer, keep the source archive and rerun with the same paths and chunk size. Tune the two spool limits with `--spool-max-bytes`, `--dest-spool-max-bytes`, and `--min-free-bytes`.

Precreate a matching table on a compatible Cassandra 5.0 target. Extract the verified archive and give the Cassandra process permission to read and move the files in the volume subtrees. Run `nodetool import "$KEYSPACE" "$TABLE" "$ABSOLUTE_VOLUME_TABLE_DIR"` for each subtree containing SSTables, then verify the recovered rows. [Cassandra snapshot and restore documentation](https://cassandra.apache.org/doc/stable/cassandra/managing/operating/backups.html).

`restore` performs the resumable, WAL-backed transfer and extraction into a new
private directory. After it succeeds, import each table's SSTables using the
matching volume path under `volumes/`:

```sh
cassandra-stream restore --source ./snapshot.tar \
  --target-dir /restore/cassandra-snapshot \
  --spool-dir /restore/state/relay \
  --dest-spool-dir /restore/state/destination

nodetool import "$KEYSPACE" "$TABLE" \
  /restore/cassandra-snapshot/volumes/0/"$KEYSPACE"/"$TABLE"
```

The tool verifies the archive and required Cassandra snapshot layout. The
target cluster must have the matching schema and version. Keep the archive and
spool paths stable when resuming; the extracted snapshot needs its own disk
space apart from the bounded spools.

`make e2e` requires Linux, Docker, and Python 3. It invokes the backup CLI against Cassandra 5.0, terminates and resumes the artifact transfer, imports the recovered SSTables on a separate instance, and compares every restored row.

## Overview

`cassandra-stream` is an experimental data movement and change data capture engine built around Apache Cassandra's distributed storage and replication architecture.

It explores how Cassandra's partitioner, token ring, immutable SSTables, and CommitLog-based CDC mechanisms can be combined into a parallel, crash-resumable, and verifiable data extraction pipeline.

Instead of treating a Cassandra export as an indivisible operation, `cassandra-stream` decomposes extraction into independently executable token ranges, persists worker progress, and tracks incremental changes through Cassandra's CDC mechanisms.

The objective is to make large-scale Cassandra data movement more parallelizable, resumable, and independently verifiable.

## Motivation

Large Cassandra clusters introduce several data movement challenges:

- **Distributed extraction:** Full-table scans across large token ranges can introduce significant read pressure.
- **Topology awareness:** Data ownership and replica placement influence how extraction workloads should be distributed.
- **Interrupted transfers:** Failed extraction workers should resume from durable progress rather than restart entire token ranges.
- **Incremental synchronization:** Changes occurring during snapshot extraction must be captured and reconciled with the destination.
- **Integrity verification:** Transferred partitions and batches need independent verification.

`cassandra-stream` investigates a design that combines token-aware extraction, durable checkpoints, CDC tracking, and cryptographic integrity verification.

## Architecture

The proposed pipeline consists of five stages:

1. **Topology discovery:** Discover cluster nodes, keyspaces, tables, partitioner configuration, and token ownership.
2. **Token-range planning:** Divide the token ring into bounded, independently executable ranges.
3. **Parallel extraction:** Extract data from coordinated snapshots or SSTable-backed workflows.
4. **Incremental CDC:** Track subsequent mutations through Cassandra's CommitLog CDC infrastructure.
5. **Integrity verification:** Generate batch hashes and Merkle proofs for destination verification.

## Core Design

| Component | Responsibility |
|---|---|
| Topology manager | Discover nodes, partitioners, and token ownership. |
| Token planner | Partition the token ring into independently executable ranges. |
| Snapshot coordinator | Coordinate snapshot metadata and extraction boundaries. |
| Shard workers | Execute parallel token-range extraction. |
| Checkpoint manager | Persist per-range recovery state. |
| CDC processor | Track CommitLog CDC segment progress. |
| Integrity engine | Generate batch hashes and Merkle proofs. |

## Key Design Decisions

### Token-Range Sharding

Cassandra distributes partition data across a token ring using its configured partitioner.

`cassandra-stream` uses token ranges as its fundamental extraction unit.

The planner investigates:

- Murmur3Partitioner token distribution.
- RandomPartitioner compatibility where relevant.
- Token-range subdivision.
- Replica ownership and placement.
- Node-aware worker scheduling.
- Uneven partition and data distribution.

Token ranges provide a natural partitioning primitive for parallel extraction without requiring application-level primary-key ordering.

### SSTable-Aware Extraction

Cassandra flushes memtables into immutable SSTables, which are subsequently managed by background compaction.

The engine investigates snapshot-backed extraction workflows and SSTable-aware processing to reduce unnecessary interference with foreground workloads.

Important considerations include:

- Snapshot lifecycle management.
- SSTable component consistency.
- Compaction and snapshot retention.
- Schema and metadata compatibility.
- Token-range filtering.
- Replica consistency.

Physical SSTable extraction and logical partition streaming are distinct workflows and should be implemented as separate extraction strategies.

### Crash-Resumable Checkpoints

Each token-range worker maintains independent progress information.

Checkpoint state may include:

- Keyspace and table identifiers.
- Node and token-range identifiers.
- Snapshot metadata.
- Last committed batch sequence.
- CDC segment tracking information.
- Integrity metadata.

Checkpoint persistence uses atomic update techniques to support recovery after process termination or infrastructure failure.

### CommitLog CDC Tracking

Cassandra exposes CommitLog segments to CDC when CDC is enabled.

The CDC processor investigates:

- CDC-enabled table mutations.
- CommitLog segment discovery.
- CDC segment lifecycle.
- Segment offsets and `_cdc.idx` metadata.
- Segment recycling and deletion.
- Replay and duplicate handling.
- Recovery after worker failure.

The implementation must distinguish CDC segment progress from ordinary CommitLog offsets: Cassandra's CDC lifecycle and segment metadata govern what is safely available for processing.

### Merkle Integrity Verification

The integrity engine computes hashes over extracted data batches and organizes them into Merkle trees.

This allows independent verification of transferred data without requiring a complete dataset comparison for every verification operation.

SHA-256 is the proposed initial hashing algorithm.

## Research Questions

1. How should token ranges be subdivided to maximize throughput without degrading cluster tail latency?
2. How should extraction account for uneven partition sizes and skewed token distributions?
3. What are the trade-offs between logical token-range extraction and SSTable-backed extraction?
4. How should compaction and snapshot retention interact with long-running extraction jobs?
5. How should CDC segment lifecycle and recycling be handled across crashes?
6. How should tombstones, TTLs, and deletes be represented in incremental synchronization?
7. How does the architecture compare with Cassandra's native snapshot, `sstableloader`, and bulk streaming workflows?

## Project Status

Experimental Murmur3 planning and Cassandra 5.0 node-local backup. The design above describes future topology discovery, token-range extraction, distributed checkpointing, CDC recovery, and dataset verification.

## License

MIT
