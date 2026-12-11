# cassandra-stream

**Verifiable Change Data Capture for Apache Cassandra — token-range partitioning, SSTable-aware extraction, CommitLog CDC tracking, crash-resumable checkpoints, and Merkle integrity verification.**

## Cassandra 5.0 snapshot transfer

The first implemented path transfers an immutable tar archive of one table's SSTable snapshot. The Rust library exposes `fingerprint_snapshot`, `transfer_snapshot`, and `verify_snapshot`. The CLI uses the same APIs. The shared backup relay bounds its two WAL spools, checkpoints durable output, and verifies the finished archive by length and BLAKE3.

```sh
cargo build --locked
make test
make e2e
```

`make e2e` requires Linux, Docker, and Python 3. It takes a real Cassandra 5.0 snapshot, terminates the CLI while it is writing, resumes the transfer, imports the recovered SSTables into a separate instance, and verifies the restored rows.

1. Take a table snapshot with `nodetool snapshot -t "$TAG" -cf "$TABLE" "$KEYSPACE"`. Archive the immutable snapshot directory including every SSTable component. Keep the source archive unchanged throughout the transfer.
2. Transfer the archive. Place the two dedicated state directories and the private output file on filesystems with appropriate capacity.

   ```sh
   cassandra-stream verify-snapshot --source snapshot.tar

   cassandra-stream snapshot-transfer --source snapshot.tar \
     --output restore.tar --state-dir ./relay-state \
     --destination-state-dir ./restore-state

   cassandra-stream verify-snapshot --source restore.tar \
     --bytes "$SOURCE_BYTES" --blake3 "$SOURCE_BLAKE3"
   ```

   Use the identity printed for the source archive. If interrupted, rerun the transfer with the same source, paths, and chunk size. Import only after verification succeeds. Tune spool capacity with `--relay-max-bytes` and `--destination-max-bytes`.

3. Precreate a matching table on a compatible Cassandra 5.0 instance. Stage the verified SSTable components under `$STAGING_ROOT/$KEYSPACE/$TABLE` with permissions for the Cassandra process to read and move the files. On the destination, run `nodetool import "$KEYSPACE" "$TABLE" "$STAGING_ROOT/$KEYSPACE/$TABLE"`. Independently verify the restored rows. [Cassandra snapshot and restore documentation](https://cassandra.apache.org/doc/stable/cassandra/managing/operating/backups.html).

The recovery boundary is the archive transfer. Snapshot coordination across a cluster, token-range extraction, and commit-log CDC are planned.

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

Experimental Cassandra 5.0 snapshot transfer. The design above describes future token-aware extraction, distributed checkpointing, CDC recovery, and dataset verification.

## License

MIT
