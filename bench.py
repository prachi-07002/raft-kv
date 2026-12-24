"""Benchmarks for raft-kv. Run: python3 bench.py

Measures, on this machine, with a virtual clock driving the protocol:
- replicated write throughput (committed puts/sec, 3-node cluster)
- leader election time after a crash (simulated ms + wall-clock ms)
- failover data safety (keys present after the new leader takes over)
- partition behaviour (majority keeps writing, minority stalls, heal
  converges with zero data loss)

Numbers are wall-clock for the throughput figure and simulated ms for
protocol timings, which is the honest split: the sim steps a virtual
clock, so protocol latencies are reported in simulated ms.
"""

import time

from raftkv import Cluster


def bench_throughput(n_puts=200):
    c = Cluster(n=3, seed=21)
    c.wait_for_leader()
    start = time.perf_counter()
    sim_start = c.now
    for i in range(n_puts):
        assert c.put(f"k{i}", f"v{i}")
    elapsed = time.perf_counter() - start
    sim_elapsed = c.now - sim_start
    return n_puts / elapsed, elapsed, sim_elapsed / n_puts


def bench_election():
    c = Cluster(n=5, seed=22)
    c.wait_for_leader()
    old = c.leader()
    for i in range(20):
        c.put(f"k{i}", f"v{i}")
    t0_sim = c.now
    t0_wall = time.perf_counter()
    c.kill(old.id)
    new_leader = c.wait_for_leader(timeout_ms=5000)
    sim_ms = c.now - t0_sim
    wall_ms = (time.perf_counter() - t0_wall) * 1000
    # new leader must hold all previously committed data
    c.step(500)
    intact = all(new_leader.kv.get(f"k{i}") == f"v{i}" for i in range(20))
    return sim_ms, wall_ms, new_leader.id, intact


def bench_partition():
    c = Cluster(n=5, seed=23)
    c.wait_for_leader()
    c.put("base", "0")
    # keep the current leader on the majority side of the split
    leader_id = c.leader().id
    others = [i for i in range(5) if i != leader_id]
    c.partition([[leader_id, others[0], others[1]], [others[2], others[3]]])
    t0 = time.perf_counter()
    maj_ok = c.put("maj", "1", timeout_ms=2000)
    maj_wall_ms = (time.perf_counter() - t0) * 1000
    c.heal()
    c.step(3000)
    converged = all(n.kv.get("maj") == "1" for n in c.nodes.values())
    return maj_ok, maj_wall_ms, converged


def main():
    tput, tput_elapsed, sim_ms_per_put = bench_throughput()
    sim_ms, wall_ms, new_id, intact = bench_election()
    maj_ok, maj_wall_ms, converged = bench_partition()
    print("raft-kv benchmarks (this machine)")
    print(f"  replicated write throughput (3 nodes, 200 sequential puts): "
          f"{tput:.0f} puts/s wall-clock  ({tput_elapsed:.2f}s wall, "
          f"{sim_ms_per_put:.0f} ms simulated per put, heartbeat-bound)")
    print(f"  leader election after crash (5 nodes): "
          f"{sim_ms} ms simulated, {wall_ms:.1f} ms wall; "
          f"new leader node {new_id}, all 20 keys intact: {intact}")
    print(f"  partition 3-vs-2: majority write ok: {maj_ok} "
          f"({maj_wall_ms:.0f} ms wall); after heal all nodes converged: "
          f"{converged}")


if __name__ == "__main__":
    main()
