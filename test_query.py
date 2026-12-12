"""Run python3 test_query.py. Each test uses real Raft and simulated deliveries."""

import unittest

from demo import Demo
from examples import leader
from query import Purchases, results


class QueryTests(unittest.TestCase):
    def setUp(self):
        # Uneven division into 12 tasks, with a matching row at the very end.
        data = Purchases(("Germany", "Japan") * 50 + ("Germany",), tuple(range(101)))
        self.demo = Demo(data)
        self.expected = sum(range(0, 101, 2))

    def test_normal_scan(self):
        self.assertEqual(self.demo.run(), self.expected)
        self.assertEqual([w.scans for w in self.demo.workers.values()], [4, 4, 4])
        self.assertEqual(len(results(leader(self.demo.sim).store)), 12)

    def test_worker_crashes_mid_scan(self):
        self.assertEqual(self.demo.run("worker"), self.expected)
        failed = self.demo.workers["B"]
        self.assertFalse(failed.alive)
        record = leader(self.demo.sim).store[failed.running["task"]]
        self.assertNotEqual(record["worker"], "B")
        self.assertGreater(record["attempt"], 1)

    def test_leader_change_keeps_the_same_coordinator(self):
        coordinator = self.demo.coordinator
        old = leader(self.demo.sim)
        self.assertEqual(self.demo.run("leader"), self.expected)
        self.assertIs(self.demo.coordinator, coordinator)
        new = leader(self.demo.sim)
        self.assertGreater(new.term, old.term)
        self.assertGreaterEqual(len(results(old.store)), 3)
        for key in results(old.store):
            self.assertEqual(new.store[key], old.store[key])

    def test_fresh_coordinator_recovers_committed_work(self):
        node = leader(self.demo.sim)
        original = self.demo.coordinator
        while len(results(node.store)) < 3:
            self.demo.step()
        committed = results(node.store)
        self.demo.crash_coordinator()
        for _ in range(20):
            self.demo.step()
        self.assertIsNone(self.demo.answer())
        self.demo.restart_coordinator()
        self.assertIsNot(self.demo.coordinator, original)
        self.assertFalse(self.demo.coordinator.sent)
        self.assertFalse(self.demo.coordinator.replies)
        self.assertFalse(self.demo.coordinator.ready)
        self.assertEqual(self.demo.run(), self.expected)
        self.assertIs(leader(self.demo.sim), node)
        self.assertEqual(sum(e.key == "query" for e in node.log), 1)
        for key, subtotal in committed.items():
            self.assertEqual(node.store[key]["total"], subtotal)
            self.assertFalse(any(task == key for task, _ in self.demo.coordinator.sent))

    def test_restart_during_election_and_pending_write(self):
        self.demo.coordinate()  # assignments proposed, none committed
        self.demo.crash_coordinator()
        self.demo.inject("leader", leader(self.demo.sim))
        self.demo.restart_coordinator()
        self.demo.step()
        self.assertFalse(self.demo.coordinator.sent)
        self.assertEqual(self.demo.run(), self.expected)

    def test_restarted_coordinator_waits_for_quorum(self):
        self.demo.toggle_quorum()
        self.demo.crash_coordinator()
        self.demo.restart_coordinator()
        for _ in range(15):
            self.demo.step()
        self.assertFalse(self.demo.coordinator.ready)
        self.assertFalse(self.demo.coordinator.sent)
        self.demo.toggle_quorum()
        self.assertEqual(self.demo.run(), self.expected)

    def test_quorum_loss_pauses_commits(self):
        for _ in range(10):
            self.demo.step()
        self.assertTrue(all(w.running for w in self.demo.workers.values()))
        self.demo.toggle_quorum()
        for _ in range(60):
            self.demo.step()
        self.assertTrue(all(w.scans == 1 and not w.running for w in self.demo.workers.values()))
        self.assertFalse(any(results(n.store) for n in self.demo.sim.nodes.values()))
        self.demo.toggle_quorum()
        self.assertEqual(self.demo.run(), self.expected)

    def test_late_and_duplicate_replies(self):
        def duplicate_results(frm, to, deliveries, rng):
            if frm in self.demo.workers:
                return deliveries + [(ms + 5, msg) for ms, msg in deliveries]
            return deliveries

        self.demo.sim.add_rule(duplicate_results)
        self.assertEqual(self.demo.run("late"), self.expected)
        node = leader(self.demo.sim)
        self.assertTrue(any(node.store[k]["attempt"] > 1 for k in results(node.store)))
        accepted = [e.key for e in node.log if e.key and e.value.get("total") is not None]
        self.assertCountEqual(accepted, [f"task-{i}" for i in range(12)])


if __name__ == "__main__":
    unittest.main()
