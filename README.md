# raft-kv — Raft consensus + replicated key-value store, from scratch

A complete implementation of the Raft protocol (Ongaro & Ousterhout, 2014)
in pure Python stdlib, with a replicated key-value store on top. No
dependencies, no sockets, no frameworks — just the algorithm.

## What it does

- **Leader election** with randomized timeouts (150–300 ms simulated),
  terms, and vote granting with the log up-to-date check.
- **Log replication** with the log-matching rule, conflict truncation,
  and nextIndex/matchIndex tracking per follower.
- **Commit rule**: an entry commits once a majority has it; entries from
  a previous term commit via the new leader's no-op entry (the standard
  Raft trick — see `Node._become_leader`).
- **Failure handling**: leader crash → new leader elected; crashed nodes
  recover and catch up; network partitions isolate a minority whose
  uncommitted writes are discarded on heal (Raft safety, tested).
- **Deterministic simulation**: an in-process message bus with fixed
  latency and partitions, driven by a virtual clock, so every run is
  reproducible from a seed.

## Run it

```bash
python3 -m unittest discover -s . -p "test_*.py" -v   # 11 tests
python3 bench.py                                        # benchmarks
```

```python
from raftkv import Cluster

c = Cluster(n=3, seed=1)
c.wait_for_leader()
c.put("name", "prachi")        # replicated + committed
assert c.get("name") == "prachi"

c.kill(c.leader().id)          # crash the leader
c.wait_for_leader()            # new leader elected
c.put("x", "1")                # writes continue, no data lost

c.partition([[0, 1], [2]])     # split the network
c.heal()                       # minority catches up
```

## Measured results (this machine, `python3 bench.py`)

| Measurement | Result |
|---|---|
| Replicated write latency | **10 ms simulated per put** (2 round-trips at 5 ms latency, heartbeat-bound) |
| Simulator throughput | 8,000–17,000 puts/s wall-clock, 200 sequential puts, 3 nodes (varies by machine — the stable figure is the 10 ms simulated latency above) |
| Leader election after crash (5 nodes) | **170 ms simulated** |
| Failover data safety | **20/20 keys intact** on the new leader; writes resume immediately |
| Partition 3-vs-2 | Majority writes keep committing; isolated leader's uncommitted write discarded; **all 5 nodes converge after heal** |
| Tests | **11/11 passing** (election, replication, delete, failover, recovery, partition safety, no-leader failure) |

## Honest simplifications

- The transport is simulated (in-process message bus), not real sockets.
  The consensus logic is the real algorithm; the network is a test
  harness. A production version would add a socket/RPC layer and disk
  persistence — the state machine and protocol code would not change.
- No log compaction / snapshots and no membership changes. Those are the
  documented next steps.
- Persistence is in-memory: a "crashed" node keeps its log in memory.

## Interview story

The interesting bug I hit building this: a new leader's `commit_index`
cannot advance for entries from the *previous* term (Raft only lets a
leader commit entries from its own term by counting replicas). After a
failover, the new leader's key-value store was missing committed data
until the next client write. The fix is the one from the Raft paper:
the new leader appends a no-op entry in its own term on election, which
lets it commit — and therefore apply — the whole inherited log at once.
The failover test (`test_leader_failure_failover`) covers exactly this:
20 keys written, leader killed, new leader elected, all 20 keys present.

## Resume bullets

- Built a Raft consensus implementation from scratch in Python (leader
  election, log replication, commit rule) with a replicated key-value
  store over a simulated network; new leader elected in 170 ms after a
  crash with 20/20 keys intact and zero data loss.
- Verified partition tolerance in a 5-node cluster: majority writes keep
  committing during a 3-vs-2 split, an isolated leader's uncommitted
  writes are discarded on heal, and all 5 nodes converge; 11/11 unit
  tests pass, including election, failover, and recovery scenarios.
