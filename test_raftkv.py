"""Tests for raft-kv. Run: python3 -m unittest discover -s . -p "test_*.py" -v"""

import unittest

from raftkv import Cluster


class TestElection(unittest.TestCase):
    def test_leader_elected(self):
        c = Cluster(n=3, seed=1)
        leader = c.wait_for_leader()
        self.assertIsNotNone(leader)
        leaders = [n for n in c.nodes.values() if n.state == "leader"]
        self.assertEqual(len(leaders), 1)

    def test_leader_elected_5_nodes(self):
        c = Cluster(n=5, seed=7)
        self.assertIsNotNone(c.wait_for_leader())
        leaders = [n for n in c.nodes.values() if n.state == "leader"]
        self.assertEqual(len(leaders), 1)

    def test_no_leader_without_majority(self):
        c = Cluster(n=3, seed=2)
        leader = c.wait_for_leader()
        # kill the leader AND one follower: a single surviving follower
        # can never win an election (needs 2 of 3 votes)
        others = [i for i in range(3) if i != leader.id]
        c.kill(leader.id)
        c.kill(others[0])
        c.step(2000)
        self.assertIsNone(c.leader())


class TestReplication(unittest.TestCase):
    def test_single_put_replicated(self):
        c = Cluster(n=3, seed=3)
        c.wait_for_leader()
        self.assertTrue(c.put("name", "prachi"))
        # put() returns once the leader commits; give followers a few
        # heartbeats to learn the new commit index and apply it
        c.step(300)
        for node in c.nodes.values():
            self.assertEqual(node.kv.get("name"), "prachi")

    def test_many_puts_consistent(self):
        c = Cluster(n=3, seed=4)
        c.wait_for_leader()
        for i in range(50):
            self.assertTrue(c.put(f"k{i}", f"v{i}"))
        c.step(300)
        expected = {f"k{i}": f"v{i}" for i in range(50)}
        for node in c.nodes.values():
            self.assertEqual(node.kv, expected)

    def test_delete(self):
        c = Cluster(n=3, seed=5)
        c.wait_for_leader()
        c.put("tmp", "1")
        self.assertTrue(c.delete("tmp"))
        c.step(300)
        for node in c.nodes.values():
            self.assertNotIn("tmp", node.kv)

    def test_get_from_leader(self):
        c = Cluster(n=3, seed=6)
        c.wait_for_leader()
        c.put("a", "1")
        self.assertEqual(c.get("a"), "1")
        self.assertIsNone(c.get("missing"))


class TestFailure(unittest.TestCase):
    def test_leader_failure_failover(self):
        c = Cluster(n=3, seed=8)
        leader = c.wait_for_leader()
        for i in range(10):
            c.put(f"k{i}", f"v{i}")
        c.kill(leader.id)
        new_leader = c.wait_for_leader()
        self.assertIsNotNone(new_leader)
        self.assertNotEqual(new_leader.id, leader.id)
        # the new leader commits its no-op entry, which applies the whole
        # inherited log; give it a few heartbeats to do so
        c.step(500)
        # no data lost across the failover
        for i in range(10):
            self.assertEqual(new_leader.kv.get(f"k{i}"), f"v{i}")
        # writes keep working after failover
        self.assertTrue(c.put("after", "failover"))
        self.assertEqual(c.get("after"), "failover")

    def test_recovered_node_catches_up(self):
        c = Cluster(n=3, seed=9)
        c.wait_for_leader()
        c.put("before", "1")
        c.kill(2)
        for i in range(5):
            c.put(f"k{i}", f"v{i}")
        c.recover(2)
        c.step(2000)
        node2 = c.nodes[2]
        self.assertEqual(node2.kv.get("before"), "1")
        for i in range(5):
            self.assertEqual(node2.kv.get(f"k{i}"), f"v{i}")
        self.assertEqual(node2.commit_index, c.leader().commit_index)

    def test_partition_isolated_leader_writes_discarded(self):
        from raftkv import LogEntry

        c = Cluster(n=5, seed=11)
        c.wait_for_leader()
        c.put("base", "0")
        old = c.leader()
        # isolate the current leader alone; the other 4 form the majority
        others = [i for i in range(5) if i != old.id]
        c.partition([[old.id], others])
        # the isolated leader still believes it is leader: a write lands
        # in its log but can never commit (no majority to replicate to)
        node = c.nodes[old.id]
        idx = node.last_log_index() + 1
        node.log.append(LogEntry(node.current_term, ("put", "stale", "1")))
        node._send_heartbeats(c.now)  # dropped by the partition
        c.step(1000)
        self.assertLess(node.commit_index, idx)
        self.assertNotIn("stale", node.kv)
        # the majority side elects a new leader and keeps working
        # (wait_for_leader would return the isolated ex-leader, so look
        # specifically for a leader among the majority nodes)
        deadline = c.now + 3000
        new_leader = None
        while c.now < deadline:
            cand = [c.nodes[i] for i in others if c.nodes[i].state == "leader"]
            if cand:
                new_leader = cand[0]
                break
            c.step(10)
        self.assertIsNotNone(new_leader)
        self.assertNotEqual(new_leader.id, old.id)
        self.assertTrue(c.put("maj", "1", timeout_ms=2000))
        # heal: the stale uncommitted entry is overwritten by the new
        # leader's log, never applied anywhere
        c.heal()
        c.step(3000)
        for n in c.nodes.values():
            self.assertEqual(n.kv.get("maj"), "1")
            self.assertNotIn("stale", n.kv)

    def test_put_fails_with_no_leader(self):
        c = Cluster(n=3, seed=12)
        c.wait_for_leader()
        c.kill(0)
        c.kill(1)
        self.assertFalse(c.put("x", "1", timeout_ms=1000))


if __name__ == "__main__":
    unittest.main()
