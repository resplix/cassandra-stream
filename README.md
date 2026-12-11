# cassandra-stream

**Verifiable Change Data Capture for Apache Cassandra — token-range partitioning, SSTable-aware extraction, CommitLog CDC tracking, crash-resumable checkpoints, and Merkle integrity verification.**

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

## Repository Structure

```text
cassandra-stream/
├── README.md
├── docker/
│   └── docker-compose.yml
├── rust/
│   ├── cmd/
│   │   ├── coordinator/
│   │   └── cassandra-stream/
│   └── internal/
│       ├── token/
│       ├── topology/
│       ├── shard/
│       ├── snapshot/
│       ├── migrate/
│       ├── cdc/
│       └── checkpoint/
├── test/
│   └── test-migration.sh
└── Makefile
```

## Quickstart

### Prerequisites

- Latest version of Rust Stable
- Docker and Docker Compose
- `cqlsh`

### Start the cluster

```bash
make db-start
make dataset
```

### Run the end-to-end pipeline

```bash
make e2e
```

### Individual operations

```bash
make migrate
make verify
make cdc-stream
make db-reset
```

The commands above describe the intended development interface and depend on their corresponding implementations being available.

## Research Questions

1. How should token ranges be subdivided to maximize throughput without degrading cluster tail latency?
2. How should extraction account for uneven partition sizes and skewed token distributions?
3. What are the trade-offs between logical token-range extraction and SSTable-backed extraction?
4. How should compaction and snapshot retention interact with long-running extraction jobs?
5. How should CDC segment lifecycle and recycling be handled across crashes?
6. How should tombstones, TTLs, and deletes be represented in incremental synchronization?
7. How does the architecture compare with Cassandra's native snapshot, `sstableloader`, and bulk streaming workflows?

## Project Status

Experimental engineering project. The repository investigates token-aware extraction, distributed checkpointing, CDC recovery, and verifiable data movement.

## License

MIT