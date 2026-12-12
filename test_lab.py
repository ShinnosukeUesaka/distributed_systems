"""Regression tests for the browser's view of the Python simulation."""

import unittest

from api.simulate import replay


class LabTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        normal = replay([])
        step = next(i for i, frame in enumerate(normal["frames"])
                    if sum(t is not None and t["total"] is not None for t in frame["tasks"]) >= 3)
        cls.run_data = replay([[step, "crash", normal["frames"][step]["leader"]]])
        cls.crash = step

    def test_vote_cast_before_majority(self):
        frames = self.run_data["frames"]
        request, reply, win = [f for f in frames if f["election"]]
        self.assertEqual([f["election"]["stage"] for f in (request, reply, win)],
                         ["request", "reply", "win"])
        candidate = win["leader"]
        voter = reply["election"]["sender"]
        self.assertEqual(request["nodes"][candidate]["votedFor"], candidate)
        self.assertEqual(reply["nodes"][voter]["votedFor"], candidate)
        self.assertIsNone(reply["leader"])
        self.assertLess(request["ms"], reply["ms"])
        self.assertLess(reply["ms"], win["ms"])
        before = next(f for f in reversed(frames) if f["ms"] < request["ms"])
        self.assertEqual(before["nodes"][candidate]["timeout"], request["ms"])
        self.assertTrue(frames[-1]["done"])
        self.assertEqual(sum(t["total"] for t in frames[-1]["tasks"]), self.run_data["reference"])

    def test_independent_coordinator_restart(self):
        step = self.crash
        run = replay([[step, "crash", "coordinator"], [step + 20, "restart", "coordinator"]])
        frames = run["frames"]
        self.assertFalse(frames[step]["coordinator"]["alive"])
        self.assertTrue(frames[step + 20]["coordinator"]["alive"])
        self.assertFalse(frames[step + 20]["coordinator"]["ready"])
        self.assertEqual(len({f["leader"] for f in frames}), 1)
        self.assertEqual(frames[-1]["answer"], run["reference"])

    def test_inspector_keeps_each_nodes_history(self):
        frames = self.run_data["frames"]
        for frame in frames:
            for node in frame["nodes"].values():
                data = self.run_data["snapshots"][node["snapshot"]]
                self.assertEqual(data["applied"], node["index"])
                expected = {e["key"]: e["value"] for e in data["log"][:data["applied"]] if e["key"]}
                self.assertEqual(data["store"], expected)
        for name, node in frames[self.crash]["nodes"].items():
            if not node["alive"]:
                self.assertEqual(node["snapshot"], frames[-1]["nodes"][name]["snapshot"])


if __name__ == "__main__":
    unittest.main()
