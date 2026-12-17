# Fault-tolerant storage in Go

A client sends a write. The server applies it, but the reply never arrives. Can the client safely try again? What if the key moves to another group of servers before the retry?

I built a versioned key/value store, replicated it with Raft and extended it to move shards between replica groups. The same question comes up at every layer. **What evidence survives a failure, and what can the next participant safely infer from it?**

[Shard migration](#moving-a-shard-when-the-reply-is-lost) · [Raft regression](#why-two-out-of-four-was-a-bug) · [Test record](docs/verification.txt) · [Five lab designs](docs/design.md)

## Moving a shard when the reply is lost

The critical rule is that **at most one group may accept writes to a shard**. My [controller](src/shardkv1/shardctrler/shardctrler.go) keeps two configurations in a versioned store. Clients read the current mapping. A replacement controller also reads the pending mapping to find work left by its predecessor.

Consider a move from A to B. B has installed the shard when the controller loses the reply and stops. This is a worked example of the recovery path.

```mermaid
sequenceDiagram
    participant M as Metadata
    participant C as Controller
    participant A as Group A
    participant B as Group B
    C->>M: Record pending configuration 8
    C->>A: Freeze shard for 8
    A-->>C: Values and key versions
    C->>B: Install for 8
    B--xC: Reply lost
    Note over C: Controller restarts
    C->>M: Read current 7 and pending 8
    C->>A: Freeze again for 8
    A-->>C: Same frozen data
    C->>B: Install again for 8
    B-->>C: Already installed
    C->>A: Delete old copy
    C->>M: Publish 8 after all moves finish
```

The [shard state machine](src/shardkv1/shardgrp/server.go) makes the retry safe. A frozen source can still answer reads and export its state again. It refuses writes. The destination checks the configuration number before replacing any data. An install for the same or an older configuration returns success without overwriting local state.

There is a cost to this ordering. A client using configuration 7 can reach a frozen shard, refresh its routing and still see 7. One slow transfer delays publication for every shard in the change. The metadata store is also a single-node service in this lab. Replicating the shard groups leaves that dependency in place.

## Following one write through the system

| Point of failure | What the implementation checks |
| --- | --- |
| The reply to a conditional write disappears | The [KV client](src/kvsrv1/client.go) retries with the original version. A later version conflict can mean the first attempt succeeded or a competing writer won. The client reports `ErrMaybe` in that case. |
| A leader loses its uncommitted log entry | The [replicated state machine](src/kvraft1/rsm/rsm.go) checks the proposing server and operation ID before delivering a result. A replacement command can occupy the same log index. |
| A follower falls behind the compacted log | [Raft](src/raft1/raft.go) transfers a snapshot when the missing prefix is no longer available. The service restores its state and resumes from the snapshot boundary. |

Two details matter for concurrency. I hold the state machine lock across proposal and waiter registration so a fast commit cannot race ahead of the caller. A single reader then applies committed operations in order. With snapshotting enabled, it starts compacting at 90% of the configured limit. A waiter covered by an incoming snapshot retries because the snapshot lacks the original reply.

## Why two out of four was a bug

The [earlier suite](docs/race-tests.txt) passed 99 tests. A later review found a case those executions missed. With four replicas, suppose the highest replicated indices are `[2, 0, 2, 0]`. Only two replicas have entry 2.

| Sorted indices | Original selection | Strict majority requires | Correct candidate |
| --- | ---: | ---: | ---: |
| `[0, 2, 2]` | 2 | 2 of 3 | 2 |
| `[0, 0, 2, 2]` | 2 | 3 of 4 | 0 |
| `[0, 1, 2, 2]` | 2 | 3 of 4 | 1 |

The old code took the upper middle element. The [fix](https://github.com/Fang-creater/MIT-6.824/commit/338f9fe) takes the **q-th largest** replicated index, where `q = floor(n / 2) + 1`. The leader still checks the entry's term before advancing the commit index directly.

The [regression test](src/raft1/quorum_test.go) computes the answer a second way. It counts acknowledgments for each entry. With two entries on the leader and zero, one or two on each follower, there are **3,279 possible combinations** across groups of two through eight. The test checks each combination with both current-term and previous-term entries. This isolates one decision in Raft. Network schedules, elections and crashes need separate tests.

[Failing and passing output](docs/quorum-regression.txt) · [Commit calculation](src/raft1/raft.go#L683)

## A different kind of retry in MapReduce

In the separate [MapReduce scheduler](src/mr/coordinator.go), a timeout can leave two workers running the same task. An attempt number lets the coordinator reject a late completion report. The [worker](src/mr/worker.go) publishes output through a temporary file and rename, but two attempts still target the same final filename. The lab relies on deterministic output. A job with external side effects would need a stronger publication protocol.

## Verification

**101 top-level tests passed with the Go race detector enabled** in the [recorded run](docs/verification.txt). The four named subcases of the quorum test are counted once.

| Component | Passed | Scenarios exercised |
| --- | ---: | --- |
| [MapReduce](src/mr/) | 7 | Parallel execution, worker crashes, output stability |
| [Versioned KV and lock](src/kvsrv1/) | 10 | Concurrent writers, lost replies, mutual exclusion |
| [Raft](src/raft1/) | 30 | Two quorum tests, elections, divergent logs, persistence, snapshots |
| [Replicated state machine](src/kvraft1/rsm/) | 8 | Leader loss, replay, snapshots |
| [Replicated KV](src/kvraft1/) | 22 | Partitions, restarts, unreliable delivery, linearizability checks |
| [Sharded KV](src/shardkv1/) | 23 | Joins, leaves, controller recovery, competing controllers |
| [Shard configuration](src/shardkv1/shardcfg/) | 1 | Configuration behavior |

Run from the repository root on Linux with Go, GNU Make and a C compiler. The first command isolates the regression. The remaining two run the full set.

```bash
go -C src test -race -count=1 -v ./raft1 -run '^TestCommit(Quorum|Frontiers)$'
make -C src RUN="-count=1" all
go -C src test -race -count=1 -v ./shardkv1/shardcfg
```

The schedules are randomized. An earlier MapReduce run timed out on a Windows-mounted path. The Linux filesystem run passed with the same ten-second task timeout. Those observations alone do not establish the cause.

## Project context

I implemented the protocols as an independent study of the [MIT 6.5840 Distributed Systems labs](https://pdos.csail.mit.edu/6.5840/). The course supplies the RPC simulator, serialization helpers, interfaces, starter programs and test harness. The [design notes](docs/design.md) describe each component. The later quorum review, fix, regression tests and documentation used AI assistance. Results are local and carry no MIT grade or enrollment claim.
