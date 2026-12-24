"""raft-kv: a from-scratch Raft consensus implementation with a replicated
key-value store, running over a deterministic in-process simulated network.

What this is
------------
A complete implementation of the Raft protocol (Ongaro & Ousterhout, 2014):
leader election with randomized timeouts, log replication, the leader
completeness / log-matching rules, commit-index advancement by majority,
and a key-value state machine applied in log order on every node.

Honest simplifications (say these in an interview, don't hide them):
- No real sockets. Nodes talk through an in-process message bus with
  configurable latency and partitions, so the consensus logic is the real
  algorithm but the transport is simulated. That is what makes it testable
  and deterministic.
- A virtual clock (milliseconds) drives election timeouts and heartbeats,
  so every run is reproducible given a seed.
- Persistence is in-memory only. A "crashed" node stops ticking but keeps
  its log in memory, so recovery resumes from its log instead of disk.
- No log compaction / snapshots and no membership changes (no joint
  consensus). Those are the documented next steps, not hidden gaps.

Usage
-----
    from raftkv import Cluster

    c = Cluster(n=3, seed=1)
    c.wait_for_leader()
    c.put("name", "prachi")      # replicated to a majority, then committed
    assert c.get("name") == "prachi"

    c.kill(leader_id)            # leader crashes
    c.wait_for_leader()          # a new leader is elected
    c.put("x", "1")              # writes keep working, no data lost

    c.partition([[0, 1], [2]])   # network split, 2 vs 1
    c.heal()                     # minority catches up

Run the tests:   python3 -m unittest discover -s . -p "test_*.py" -v
Run the bench:   python3 bench.py
"""

import random
from dataclasses import dataclass, field

HEARTBEAT_MS = 50
ELECTION_TIMEOUT_MIN = 150
ELECTION_TIMEOUT_MAX = 300
NET_LATENCY_MS = 5


@dataclass
class LogEntry:
    term: int
    command: object  # ('put', key, value) | ('del', key) | None (dummy)


@dataclass
class Message:
    kind: str  # RequestVote | RequestVoteResponse | AppendEntries |
    # AppendEntriesResponse
    term: int
    sender: int
    payload: dict = field(default_factory=dict)


class Node:
    """One Raft server. State is follower / candidate / leader."""

    def __init__(self, node_id, cluster, rng):
        self.id = node_id
        self.cluster = cluster
        self.rng = rng
        self.state = "follower"
        self.current_term = 0
        self.voted_for = None
        self.log = [LogEntry(0, None)]  # index 0 is a dummy entry
        self.commit_index = 0
        self.last_applied = 0
        self.kv = {}
        self.votes = set()
        self.next_index = {}
        self.match_index = {}
        self.election_deadline = 0
        self.last_heartbeat = 0
        self.alive = True
        self.reset_election_timer(0)

    # -- helpers ---------------------------------------------------------
    def reset_election_timer(self, now):
        self.election_deadline = now + self.rng.randint(
            ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX
        )

    def last_log_index(self):
        return len(self.log) - 1

    def last_log_term(self):
        return self.log[-1].term

    def _step_down(self, term):
        self.state = "follower"
        self.current_term = term
        self.voted_for = None

    # -- ticking ---------------------------------------------------------
    def tick(self, now):
        if not self.alive:
            return
        if self.state == "leader":
            if now - self.last_heartbeat >= HEARTBEAT_MS:
                self.last_heartbeat = now
                self._send_heartbeats(now)
        elif now >= self.election_deadline:
            self._start_election(now)

    def _start_election(self, now):
        self.state = "candidate"
        self.current_term += 1
        self.voted_for = self.id
        self.votes = {self.id}
        self.reset_election_timer(now)
        for peer in self.cluster.peers(self.id):
            self.cluster.send(
                self.id,
                peer,
                Message(
                    "RequestVote",
                    self.current_term,
                    self.id,
                    {
                        "last_log_index": self.last_log_index(),
                        "last_log_term": self.last_log_term(),
                    },
                ),
            )

    def _become_leader(self, now):
        self.state = "leader"
        # Raft's standard trick: a new leader appends a no-op entry in its
        # own term. A leader may only advance the commit index for entries
        # from its own term, so without this, entries committed by the
        # previous leader would sit unapplied on the new leader until the
        # next client write. The no-op lets the new leader commit (and
        # therefore apply) the whole inherited log immediately.
        self.log.append(LogEntry(self.current_term, None))
        for peer in self.cluster.peers(self.id):
            self.next_index[peer] = self.last_log_index() + 1
            self.match_index[peer] = 0
        self.last_heartbeat = now
        self._send_heartbeats(now)

    def _send_heartbeats(self, now):
        for peer in self.cluster.peers(self.id):
            self._send_append(peer, now)

    def _send_append(self, peer, now):
        nxt = self.next_index.get(peer, self.last_log_index() + 1)
        prev_index = nxt - 1
        prev_term = self.log[prev_index].term if prev_index >= 1 else 0
        entries = self.log[nxt:]
        self.cluster.send(
            self.id,
            peer,
            Message(
                "AppendEntries",
                self.current_term,
                self.id,
                {
                    "prev_log_index": prev_index,
                    "prev_log_term": prev_term,
                    "entries": list(entries),
                    "leader_commit": self.commit_index,
                },
            ),
        )

    # -- message handling ------------------------------------------------
    def receive(self, msg, now):
        if not self.alive:
            return
        if msg.kind == "RequestVote":
            self._on_request_vote(msg, now)
        elif msg.kind == "RequestVoteResponse":
            self._on_request_vote_response(msg, now)
        elif msg.kind == "AppendEntries":
            self._on_append_entries(msg, now)
        elif msg.kind == "AppendEntriesResponse":
            self._on_append_entries_response(msg, now)

    def _reply(self, msg, kind, granted, now, extra=None):
        payload = {"granted": granted}
        if extra:
            payload.update(extra)
        self.cluster.send(
            self.id, msg.sender, Message(kind, self.current_term, self.id, payload)
        )

    def _on_request_vote(self, msg, now):
        if msg.term < self.current_term:
            self._reply(msg, "RequestVoteResponse", False, now)
            return
        if msg.term > self.current_term:
            self._step_down(msg.term)
        cand_term = msg.payload["last_log_term"]
        cand_index = msg.payload["last_log_index"]
        up_to_date = (cand_term > self.last_log_term()) or (
            cand_term == self.last_log_term() and cand_index >= self.last_log_index()
        )
        grant = (self.voted_for is None or self.voted_for == msg.sender) and up_to_date
        if grant:
            self.voted_for = msg.sender
            self.reset_election_timer(now)
        self._reply(msg, "RequestVoteResponse", grant, now)

    def _on_request_vote_response(self, msg, now):
        if self.state != "candidate" or msg.term != self.current_term:
            return
        if msg.payload.get("granted"):
            self.votes.add(msg.sender)
            if len(self.votes) > len(self.cluster.nodes) // 2:
                self._become_leader(now)

    def _on_append_entries(self, msg, now):
        if msg.term < self.current_term:
            self._reply(
                msg, "AppendEntriesResponse", False, now, {"match_index": 0}
            )
            return
        if msg.term > self.current_term:
            self._step_down(msg.term)
        if self.state == "candidate":
            self.state = "follower"
        self.reset_election_timer(now)
        p = msg.payload
        prev_index = p["prev_log_index"]
        if prev_index > self.last_log_index():
            self._reply(
                msg, "AppendEntriesResponse", False, now, {"match_index": 0}
            )
            return
        if prev_index >= 1 and self.log[prev_index].term != p["prev_log_term"]:
            self._reply(
                msg, "AppendEntriesResponse", False, now, {"match_index": 0}
            )
            return
        idx = prev_index
        for entry in p["entries"]:
            idx += 1
            if idx <= self.last_log_index():
                if self.log[idx].term != entry.term:
                    self.log = self.log[:idx]
                    self.log.append(entry)
            else:
                self.log.append(entry)
        if p["leader_commit"] > self.commit_index:
            self.commit_index = min(p["leader_commit"], self.last_log_index())
            self._apply_committed()
        self._reply(
            msg,
            "AppendEntriesResponse",
            True,
            now,
            {"match_index": prev_index + len(p["entries"])},
        )

    def _on_append_entries_response(self, msg, now):
        if self.state != "leader" or msg.term != self.current_term:
            return
        peer = msg.sender
        if msg.payload.get("granted"):
            match = msg.payload["match_index"]
            self.match_index[peer] = match
            self.next_index[peer] = match + 1
            self._advance_commit()
        else:
            self.next_index[peer] = max(1, self.next_index.get(peer, 1) - 1)
            self._send_append(peer, now)

    # -- commit / apply --------------------------------------------------
    def _advance_commit(self):
        for n in range(self.commit_index + 1, self.last_log_index() + 1):
            if self.log[n].term != self.current_term:
                continue
            count = 1  # the leader itself
            for peer in self.cluster.peers(self.id):
                if self.match_index.get(peer, 0) >= n:
                    count += 1
            if count > len(self.cluster.nodes) // 2:
                self.commit_index = n
        self._apply_committed()

    def _apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied]
            if entry.command is None:
                continue
            op = entry.command[0]
            if op == "put":
                self.kv[entry.command[1]] = entry.command[2]
            elif op == "del":
                self.kv.pop(entry.command[1], None)


class Network:
    """In-process message bus with fixed latency and partitions."""

    def __init__(self, latency=NET_LATENCY_MS):
        self.latency = latency
        self.queue = []  # (deliver_at, sender, receiver, message)
        self.groups = None  # None = fully connected; else list of sets

    def can_communicate(self, a, b):
        if self.groups is None:
            return True
        return any(a in g and b in g for g in self.groups)

    def send(self, now, sender, receiver, msg):
        if self.can_communicate(sender, receiver):
            self.queue.append((now + self.latency, sender, receiver, msg))


class Cluster:
    """A Raft cluster on a virtual clock. All times are simulated ms."""

    def __init__(self, n=3, seed=1, latency=NET_LATENCY_MS):
        self.network = Network(latency)
        self.nodes = {
            i: Node(i, self, random.Random(seed * 1000 + i)) for i in range(n)
        }
        self.now = 0

    def peers(self, node_id):
        return [i for i in self.nodes if i != node_id]

    def send(self, sender, receiver, msg):
        self.network.send(self.now, sender, receiver, msg)

    def step(self, ms=1):
        for _ in range(ms):
            self.now += 1
            due = [q for q in self.network.queue if q[0] <= self.now]
            self.network.queue = [q for q in self.network.queue if q[0] > self.now]
            for _, sender, receiver, msg in due:
                node = self.nodes[receiver]
                if node.alive:
                    node.receive(msg, self.now)
            for node in self.nodes.values():
                node.tick(self.now)

    def leader(self):
        """The current leader. If a stale ex-leader is isolated by a
        partition, the leader with the highest term is the live one."""
        leaders = [
            n for n in self.nodes.values() if n.alive and n.state == "leader"
        ]
        if not leaders:
            return None
        return max(leaders, key=lambda n: n.current_term)

    def wait_for_leader(self, timeout_ms=5000):
        start = self.now
        while self.now - start < timeout_ms:
            if self.leader() is not None:
                return self.leader()
            self.step(10)
        return self.leader()

    def put(self, key, value, timeout_ms=5000):
        """Replicate a put through the leader. Returns True if committed."""
        leader = self.wait_for_leader(timeout_ms)
        if leader is None:
            return False
        idx = leader.last_log_index() + 1
        leader.log.append(LogEntry(leader.current_term, ("put", key, value)))
        leader._send_heartbeats(self.now)
        start = self.now
        while self.now - start < timeout_ms:
            if leader.commit_index >= idx and leader.last_applied >= idx:
                return True
            self.step(10)
        return leader.commit_index >= idx

    def delete(self, key, timeout_ms=5000):
        leader = self.wait_for_leader(timeout_ms)
        if leader is None:
            return False
        idx = leader.last_log_index() + 1
        leader.log.append(LogEntry(leader.current_term, ("del", key)))
        leader._send_heartbeats(self.now)
        start = self.now
        while self.now - start < timeout_ms:
            if leader.commit_index >= idx and leader.last_applied >= idx:
                return True
            self.step(10)
        return leader.commit_index >= idx

    def get(self, key, default=None):
        leader = self.leader()
        if leader is None:
            raise RuntimeError("no leader available")
        return leader.kv.get(key, default)

    def kill(self, node_id):
        self.nodes[node_id].alive = False

    def recover(self, node_id):
        node = self.nodes[node_id]
        node.alive = True
        node.reset_election_timer(self.now)

    def partition(self, groups):
        """Split the network, e.g. partition([[0, 1], [2]])."""
        self.network.groups = [set(g) for g in groups]

    def heal(self):
        self.network.groups = None

    def state_summary(self):
        return {
            "now_ms": self.now,
            "leader": self.leader().id if self.leader() else None,
            "terms": {i: n.current_term for i, n in self.nodes.items()},
            "states": {i: n.state for i, n in self.nodes.items()},
            "commit": {i: n.commit_index for i, n in self.nodes.items()},
            "kv_size": {i: len(n.kv) for i, n in self.nodes.items()},
        }
