# Distributed Systems in Go

**Raft consensus, replicated storage and shard migration**

Independent implementation of the five laboratory assignments in [MIT 6.5840 Distributed Systems](https://pdos.csail.mit.edu/6.5840/)

I implemented a versioned key/value service and extended it to support replication, log compaction and dynamic shard placement. My principal design constraint was to preserve the order of writes across two distinct events, a change of leader within a replica group and a change of ownership between groups. I evaluated both cases under the course failure model and added targeted tests for quorum selection and recovery during migration.

![Shard ownership at four recovery points. Only A, neither group, only B, and only B accept writes in successive states.](assets/migration.png)

*Figure 1. States recovered from snapshots of two shard servers. The interval without a writable owner is the availability cost of freezing the source before transfer. Each column represents a separate [replay test](docs/handoff-replay.txt).*

[Implementation notes](docs/design.md) · [Test record](docs/verification.txt) · [Quorum regression](docs/quorum-regression.txt) · [Reproduction](#reproduction)

## 1. Implementation and evaluation

The five labs share a failure model in which a remote call may take effect even when the caller receives no reply. In MapReduce this leads to repeated execution. In the storage service it affects conditional writes, command completion and ownership transfer. I used a different identifier for each of these cases because each identifier has a different lifetime.

| Lab | Implementation | Principal failure case | Tests passed |
| --- | --- | --- | ---: |
| 1 | [MapReduce](src/mr/) | A worker reports completion after reassignment | 7 |
| 2 | [Versioned KV](src/kvsrv1/) and [lock](src/kvsrv1/lock/lock.go) | A write succeeds but the reply is lost | 10 |
| 3 | [Raft, parts A–D](src/raft1/raft.go) | Replicas diverge after partition or restart | 30 |
| 4 | [State machine](src/kvraft1/rsm/rsm.go) and [replicated KV](src/kvraft1/) | A new leader replaces a pending command | 30 |
| 5 | [Sharded KV, parts A–C](src/shardkv1/) and [configuration](src/shardkv1/shardcfg/) | A controller stops during a transfer | 24 |

The [recorded run](docs/verification.txt) passed **101 top-level tests with Go's race detector enabled**, including two additional quorum tests. Lab 4 comprises eight state-machine tests and 22 service tests. Lab 5 comprises 23 service tests and one configuration test. The subsequent snapshot replay experiment in Section 4 is reported separately.

### Task attempts and conditional writes

In [MapReduce](src/mr/coordinator.go), I assign a version to each dispatch. The coordinator accepts completion only for the active attempt. The [worker](src/mr/worker.go) publishes its output with a rename, so readers avoid partially written files. Two attempts can still write to the same final path. The design therefore relies on deterministic task output.

The [KV client](src/kvsrv1/client.go) faces a stricter requirement. If a retry encounters a version conflict, the previous attempt may have committed or a concurrent writer may have advanced the version. Returning `ErrMaybe` preserves that distinction for the caller. Repeating an unconditional write would discard it.

| Lab 1 · Parallel execution and worker failure | Lab 2 · Versioned writes | Lab 2 · Lock contention |
| :---: | :---: | :---: |
| [![MapReduce terminal output](assets/lab1-mapreduce-test.png)](assets/lab1-mapreduce-test.png) | [![Versioned KV terminal output](assets/lab2-kvsrv1.png)](assets/lab2-kvsrv1.png) | [![Concurrent lock terminal output](assets/lab2-lock1.png)](assets/lab2-lock1.png) |

*Figure 2. Original terminal captures from the first two labs. The images open at full resolution. Timings throughout the screenshot collection belong to earlier runs.*

## 2. Consensus and recovery

I implemented leader election, log replication, conflict recovery, persistent state and snapshot installation in [Raft](src/raft1/raft.go). Term and index information in a rejection lets the leader skip conflicting prefixes. If a follower needs entries that have already been compacted, the leader sends a snapshot and resumes replication at its boundary.

### A counterexample for even-sized groups

The initial implementation passed the [99-test run](docs/race-tests.txt). Reviewing the commit rule exposed a safety defect that those executions missed. For a four-member group with replicated indices `[2, 1, 0, 2]`, the upper median is 2. Only two members have stored that entry. A different pair could form the same apparent quorum without sharing a replica.

![Replication matrix showing three copies of index 1 and two copies of index 2. Only index 1 meets the threshold.](assets/quorum.png)

*Figure 3. [Observed counterexample](docs/quorum-regression.txt) for two entries in the current term. The old calculation returned index 2. The corrected calculation returns index 1.*

A strict majority requires `q = floor(n / 2) + 1` replicas. The [corrected rule](https://github.com/Fang-creater/MIT-6.824/commit/338f9fe) takes the q-th largest replicated index and applies Raft's current-term condition. The [independent test](src/raft1/quorum_test.go) counts acknowledgements for each candidate directly. With a two-entry leader log and follower prefixes of length zero, one or two, it checks **3,279 combinations** for groups of two to eight replicas under both current-term and previous-term conditions.

| 3A · Leader election | 3B · Log replication | 3C · Persistence |
| :---: | :---: | :---: |
| [![Election tests](assets/lab3-3a-election.png)](assets/lab3-3a-election.png) | [![Replication tests](assets/lab3-3b-replication.png)](assets/lab3-3b-replication.png) | [![Persistence tests](assets/lab3-3c-persist.png)](assets/lab3-3c-persist.png) |

*Figure 4. Selected Raft test runs. The [complete Raft capture](assets/lab3-full.png) includes snapshot installation and restart tests in Part 3D.*

## 3. Replicated state machine

I separated command submission from the application of committed entries. The [state machine](src/kvraft1/rsm/rsm.go) holds its lock across the call to `Start` and the registration of a waiting client. This prevents a fast commit from reaching the application before the waiter exists.

A log index identifies a position, but an uncommitted command can be replaced at that position after an election. I therefore compare the proposing server and operation identifier before returning a result. If either differs, the original caller retries. A single reader applies committed operations in order.

With compaction enabled, the service begins snapshotting when persistent Raft state reaches 90% of its configured limit. Restoring a snapshot recovers the application state and the last applied index. A caller whose pending entry is covered by an incoming snapshot must retry because the original reply is unavailable.

## 4. Shard migration under interruption

I separated the **current configuration** used for routing from the **pending configuration** used for recovery. A conditional write to the metadata store resolves competing proposals. Several controllers can subsequently resume the same pending change. The [shard servers](src/shardkv1/shardgrp/server.go) must therefore tolerate repeated operations.

The [controller](src/shardkv1/shardctrler/shardctrler.go) freezes the source, installs the values and versions at the destination, deletes the source copy and publishes the new configuration after all transfers finish. During the freeze, the source can answer reads. It rejects writes so that the exported state remains stable.

The [replay experiment](src/shardkv1/shardgrp/handoff_test.go) restores two fresh servers at each boundary in Figure 1. It then reissues the transfer and verifies the value and version after three potentially destructive events.

| Event | Property checked |
| --- | --- |
| The destination installed the state before interruption | Replaying the transfer retains the original value at version 1. |
| A delayed installation arrives after the destination accepts a write | The newer value at version 2 survives the duplicate installation. |
| The shard returns to its original group, followed by a delayed deletion | The previous configuration cannot delete the returned shard. |

The replay operates directly on state-machine methods. The course tests exercise the RPC path, controller failures and partitions. The [focused checks](docs/handoff-replay.txt) passed 100 repetitions of the same cases. These repetitions do not represent independent network schedules.

| Lab 4 · Replicated state machine and KV service | Lab 5 · Reconfiguration and controller recovery |
| :---: | :---: |
| [![Lab 4 original output](assets/lab4.png)](assets/lab4.png) | [![Lab 5 original output](assets/lab5.png)](assets/lab5.png) |

*Figure 5. Original service-level tests, including snapshot recovery, concurrent clients and controller failure.*

### Availability limits

A slow transfer delays publication of the entire configuration. The source can remain frozen while a client still reads the old routing table. In addition, the metadata store is the single-node KV service from Lab 2. Replication of the shard groups alone cannot preserve reconfiguration progress when that store is unavailable.

## Reproduction

Use Linux with Go, GNU Make and a C compiler. From the repository root, the first two commands run the focused checks. The remaining commands reproduce the packages in the 101-test record.

```bash
go -C src test -race -count=1 -v ./raft1 -run '^TestCommit(Quorum|Frontiers)$'
go -C src test -race -count=1 -v ./shardkv1/shardgrp -run '^TestHandoffReplay$'
make -C src RUN="-count=1" all
go -C src test -race -count=1 -v ./shardkv1/shardcfg
```

The tests use randomized schedules. I used the Linux filesystem in WSL2 for the full run after a MapReduce timeout on a Windows-mounted path. Both runs used the same ten-second task timeout. With Matplotlib installed, `python docs/plot_evidence.py` rebuilds Figures 1 and 3 from the test records.

## Attribution

The [MIT laboratories](https://pdos.csail.mit.edu/6.5840/schedule.html) supply the simulator, serialization library, interfaces, starter programs and test harness. My implementation covers the scheduling, replication and storage protocols. The later quorum correction, targeted regression tests, figures and documentation were developed with AI assistance. All results are local measurements from independent study.
