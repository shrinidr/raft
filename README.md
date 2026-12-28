# Raft Consensus in Go

An implementation of the [Raft consensus protocol](https://raft.github.io/raft.pdf) with
leader election and log replication for a fault-tolerant replicated state machine.
Raft peers talk only over RPC, which includes `labrpc` network delay, reordering
and dropping messages, and partitioning or crashing servers, to simulate real-world failures.

## Implementation

- **Leader election:** randomized election timeouts in the 400-500ms range and 120ms
  heartbeats, within a 10 heartbeats/sec budget. A new leader takes over within
  5 seconds of a failure, and split votes are avoided under repeated elections.
- **Log replication:** the leader replicates entries with `AppendEntries` RPCs, sent
  concurrently to each peer. Committed entries are delivered in order on `applyCh`.
- **Commit rule:** the leader commits up to the median of the followers' sorted
  `matchIndex`, and only for entries from its current term.
- **Fast log repair:** when a follower's log diverges, it replies with a conflict
  term and conflict index. The leader then backs `nextIndex` up past the whole
  conflicting term in a single RPC round trip, instead of one entry at a time.

## Interface

```go
rf := raft.Make(peers, me, applyCh)          // create a Raft peer
index, term, isLeader := rf.Start(command)    // propose a new log entry
term, isLeader := rf.GetState()               // current term and leadership
```

## Layout

- `raft/raft.go`: the Raft implementation
- `raft/test_test.go`, `raft/config.go`: test harness covering elections, failures,
  partitions and unreliable networks
- `labrpc/`: simulated RPC network with fault injection
- `labgob/`: RPC encoding

## Running the tests

```
cd raft
go test -race -run 3A   # leader election
go test -race -run 3B   # log replication
```

The test harness, `labrpc` and `labgob` come from the MIT 6.824/6.5840 distributed
systems lab framework.
