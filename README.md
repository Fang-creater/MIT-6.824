# Fault-tolerant storage in Go

What happens when a controller crashes halfway through moving a shard? This project builds a versioned key/value service, replicates it with Raft and then moves data between independent replica groups. A separate MapReduce implementation explores how workers recover from failures and retries.

**99 tests passed with Go's race detector enabled**, including 28 Raft tests and 23 sharded-service tests. [Test names and timings](docs/race-tests.txt) · [Design notes](docs/design.md) · [Reproduction](#reproduce-the-checks)

## From a request to a committed result

```mermaid
flowchart TD
    C[Client] -->|Look up shard| K[Configuration controller]
    K -->|Current and pending configurations| V[Versioned KV]
    C -->|Get or conditional Put| S[Shard group]
    S --> R[Replicated state machine]
    R -->|Propose command| L[Raft replicas]
    L -->|Committed entries and snapshots| R
    R -->|Apply in order| A[Versioned shard data]
    K -.->|Reconfigure| S
    K -.->|Reconfigure| D[Destination group]
```

The [replicated state machine](src/kvraft1/rsm/rsm.go) tracks the identity of the operation expected at each log index. After a leader change, a different command can occupy that index. Checking identity prevents a waiting caller from receiving another operation's result.

## Recovery during migration

Consider a shard moving from group A to group B. The [controller](src/shardkv1/shardctrler/shardctrler.go) records the proposed configuration separately from the one clients can see.

| Failure point | Recovery mechanism |
| --- | --- |
| A stops accepting writes before B installs the data | The pending configuration identifies the unfinished move. A replacement controller can retry it. |
| B installs the shard but the reply is lost | The [shard server](src/shardkv1/shardgrp/server.go) checks the configuration number when processing repeated migration requests. |
| Old clients still route to A | A frozen shard rejects writes. Clients refresh routing on a wrong-group response. |

The controller deletes the old copy after installation and publishes the new routing configuration once transfers finish. The controller's metadata store is the single-node KV service from Lab 2. Its availability remains a dependency.

## Test coverage

| Component | Passed | Scenarios exercised |
| --- | ---: | --- |
| [MapReduce](src/mr/) | 7 | Parallel execution, worker crashes, output stability |
| [Versioned KV and lock](src/kvsrv1/) | 10 | Concurrent writers, lost replies, mutual exclusion |
| [Raft](src/raft1/) | 28 | Elections, divergent logs, persistence, snapshots |
| [Replicated state machine](src/kvraft1/rsm/) | 8 | Leader loss, replay, snapshots |
| [Replicated KV](src/kvraft1/) | 22 | Partitions, restarts, unreliable delivery, linearizability checks |
| [Sharded KV](src/shardkv1/) | 23 | Joins, leaves, controller recovery, competing controllers |
| [Shard configuration](src/shardkv1/shardcfg/) | 1 | Configuration behavior |

## Reproduce the checks

Use Linux with Go, GNU Make and a C compiler. The course Makefile builds the executables and plug-ins used by the tests. From the repository root:

```bash
make -C src RUN="-count=1" all
go -C src test -race -count=1 -v ./shardkv1/shardcfg
```

For a shorter check, run `make -C src RUN="-count=1 -run 3A" raft1`.

The [recorded run](docs/race-tests.txt) used Go 1.26.8 on WSL2 on 17 December 2026. It ran the seven Makefile targets in three groups with caching disabled and checked the configuration package separately. The first MapReduce run timed out on a Windows-mounted path. With the same source and 10-second task timeout, all seven MapReduce tests passed on the Linux filesystem. The test schedules are randomized. Passing a run covers the observed executions only.

## Project context

Independent implementation work based on the [MIT 6.5840 Distributed Systems labs](https://pdos.csail.mit.edu/6.5840/). The course provides the RPC simulator, serialization helpers, test framework, interfaces and starter programs. The [design notes](docs/design.md) separate those components from the implementation work. These are local test results, with no claim of an MIT grade or enrollment.
