# raft-kv

A fault-tolerant, sharded key/value store in Go built on the Raft consensus algorithm.

The project has three layers: Raft itself, a linearizable key/value service replicated by a single Raft group, and a sharded store where many Raft groups each own a subset of shards and hand them off as the cluster grows or shrinks.

## Features

**Raft (`raft/`)**
- Leader election with randomized timeouts
- Log replication with fast conflict backoff (followers return the conflicting term and its first index, so the leader skips a whole term per round trip)
- Commit rule restricted to current-term entries
- Persistent term, vote and log, with an in-memory persister for tests and a file persister that writes atomically
- Log compaction: services hand Raft a snapshot, Raft trims its log and ships the snapshot to lagging followers with `InstallSnapshot`

**Key/value service (`kvraft/`)**
- `Get`, `Put` and `Append` with linearizable semantics; reads go through the log too
- Exactly-once writes: each client tags requests with an id and sequence number, and every replica keeps a dedup table that travels with snapshots
- Automatic snapshots once Raft state passes a size limit

**Sharding (`shardctrler/`, `shardkv/`)**
- A Raft-replicated controller stores numbered configurations and supports `Join`, `Leave`, `Move` and `Query`
- Deterministic rebalancing that keeps groups within one shard of each other and moves as few shards as possible
- Replica groups advance one configuration at a time; each shard moves through `Serving`, `Pulling`, `BePulling` and `GCing`, and every step is a log entry, so all replicas in a group agree on ownership
- Shard data and dedup tables are pulled by the new owner, then the old owner is told to delete its copy

**Networking**
- `internal/simnet`: an in-process network that drops, delays and reorders messages, partitions servers into groups, and crashes or restarts them. All tests run on it.
- `transport/`: the same RPC handlers served over gRPC (gob codec), used by the command-line binaries

## Layout

```
raft/            consensus: election, replication, snapshots, persistence
kvraft/          replicated key/value server and client
shardctrler/     configuration service and rebalancing
shardkv/         sharded key/value groups with shard migration and cleanup
internal/rpc/    RPC handler registry shared by both transports
internal/simnet/ fault-injection network for tests
transport/       gRPC transport
cmd/kvserver     run one replica
cmd/kvctl        command-line client
```

## Building

Requires Go 1.22 or newer.

```bash
go mod tidy
make build
```

## Running a local cluster

```bash
make cluster                           # three replicas on ports 7000-7002
./bin/kvctl put greeting hello
./bin/kvctl append greeting ", world"
./bin/kvctl get greeting
```

Kill any one replica and the cluster keeps serving; restart it with the same `-data` directory and it catches up from its log or a snapshot.

## Tests

```bash
make test          # quick suite
make test-long     # randomized crash, partition and unreliable-network runs
make race          # quick suite under the race detector
```

The long suite includes:
- random rounds of crashes, restarts and partitions over a lossy network that delays and reorders replies, checking that every peer applies the same command at every index
- concurrent clients appending to the KV service through partitions, full-cluster crashes and snapshots, checking that each client's appends appear exactly once and in order
- clients appending while groups join and leave, checking that no write is lost or duplicated during shard migration
