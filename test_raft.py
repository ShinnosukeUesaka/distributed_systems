"""Run with python test_raft.py or replay the scenarios with visualization.py."""

from functools import partial
from unittest import TestCase

from dslabs import Cluster, partition
from examples import cluster, run_until
from main import NotLeaderError, RaftNode
from raft_types import AppendEntries, LogEntry

assert_raises = TestCase().assertRaises


class _Scheduler:
    def now_ms(self) -> int:
        return 0

    def call_later(self, ms: int, cb) -> object:
        return lambda: None


class _Transport:
    def __init__(self) -> None:
        self.sent: list[tuple[str, dict]] = []

    def send(self, to: str, msg: dict) -> None:
        self.sent.append((to, msg))

    def note(self, text: str) -> None:
        pass


def node(node_id: str = "n2", peers: list[str] | None = None) -> tuple[RaftNode, _Transport]:
    transport = _Transport()
    raft = RaftNode(node_id, peers or ["n1", "n2", "n3"], transport, _Scheduler(), seed=0)
    return raft, transport


def vote(frm: str, candidate: str, term: int, last_index: int = 0, last_term: int = 0) -> dict:
    return {
        "from": frm,
        "type": "request_vote",
        "term": term,
        "candidate_id": candidate,
        "last_log_index": last_index,
        "last_log_term": last_term,
    }


def test_vote_rules() -> None:
    raft, transport = node()

    raft.on_message(vote("n1", "n1", term=1))
    assert transport.sent[-1][1]["vote_granted"] is True
    assert raft.voted_for == "n1" and raft.term == 1

    # A retry of the same request is granted again. A second candidate is not.
    raft.on_message(vote("n1", "n1", term=1))
    assert transport.sent[-1][1]["vote_granted"] is True
    raft.on_message(vote("n3", "n3", term=1))
    assert transport.sent[-1][1]["vote_granted"] is False
    assert raft.voted_for == "n1"

    # An older term cannot win a vote or move this node backwards.
    raft.on_message(vote("n3", "n3", term=0, last_index=5, last_term=9))
    assert transport.sent[-1][1]["vote_granted"] is False
    assert transport.sent[-1][1]["term"] == 1
    assert raft.term == 1

    # A newer term is adopted, but a shorter log is still refused.
    raft.log.append(LogEntry(1, "k", "mine"))
    raft.on_message(vote("n3", "n3", term=2, last_index=0, last_term=0))
    assert raft.term == 2 and raft.voted_for == ""
    assert transport.sent[-1][1]["vote_granted"] is False

    # The same candidate wins once its log catches up.
    raft.on_message(vote("n3", "n3", term=3, last_index=1, last_term=1))
    assert transport.sent[-1][1]["vote_granted"] is True
    assert raft.voted_for == "n3"


fast_cluster = partial(cluster, latency_ms=(1, 5))


def leaders(sim: Cluster) -> list[str]:
    return [nid for nid, n in sim.nodes.items() if n.role == "leader"]


def test_election_commits_on_every_node() -> None:
    sim = fast_cluster()
    sim["n1"].start_election()
    run_until(sim, lambda: leaders(sim) == ["n1"])

    leader = sim.nodes["n1"]
    sim.put("n1", "x", 1)
    run_until(sim, lambda: sim.values("x") == {"n1": 1, "n2": 1, "n3": 1})

    assert {n.leader for n in sim.nodes.values()} == {"n1"}
    assert {n.term for n in sim.nodes.values()} == {leader.term}
    assert [n.commit_index for n in sim.nodes.values()] == [1, 1, 1]


def test_divergent_log_is_replaced() -> None:
    sim = fast_cluster(seed=1)
    follower = sim.nodes["n2"]
    follower.term = 1
    follower.log.append(LogEntry(1, "old", 9))

    candidate = sim.nodes["n1"]
    candidate.term = 1
    candidate.start_election()
    run_until(sim, lambda: leaders(sim) == ["n1"])

    leader = sim.nodes["n1"]
    sim.put("n1", "x", 2)
    run_until(sim, lambda: sim.values("x") == {"n1": 2, "n2": 2, "n3": 2})

    assert [(e.term, e.key, e.value) for e in follower.log] == [(leader.term, "x", 2)]
    assert follower.client_get("old") is None


def test_single_node() -> None:
    sim = cluster(1)
    run_until(sim, lambda: leaders(sim) == ["n1"])
    index = sim.put("n1", "x", 1)
    assert sim["n1"].commit_index == index == 1
    assert sim.get("n1", "x") == 1


def test_step_down_and_catch_up() -> None:
    """Only the old leader has the latest log among the two remaining nodes."""
    sim = fast_cluster()
    cut = partition({"n2"})
    sim.add_rule(cut)
    sim["n1"].start_election()
    run_until(sim, lambda: leaders(sim) == ["n1"])
    sim.put("n1", "x", 1)
    sim.put("n1", "y", 2)
    sim.run_until(4_000)  # let the original election timer expire
    assert sim["n3"].commit_index == 2
    assert sim["n2"].term > sim["n1"].term
    assert not sim["n2"].log

    sim.add_rule(partition({"n3"}))
    sim.remove_rule(cut)
    run_until(sim, lambda: sim["n1"].role == "follower")
    run_until(sim, lambda: sim["n1"].role == "leader", limit_ms=15_000)
    run_until(sim, lambda: sim["n2"].last_applied == 2)
    assert sim["n2"].log == sim["n1"].log
    assert sim["n2"].store == {"x": 1, "y": 2}


def test_follower_only_applies_matching_prefix() -> None:
    follower, _ = node()
    follower.log = [LogEntry(1, "x", 1), LogEntry(1, "obsolete", 9)]
    # This heartbeat confirms only index 1. Index 2 still needs replacement.
    heartbeat = AppendEntries(term=2, leader_id="n1", prev_log_index=1,
                              prev_log_term=1, entries=[], leader_commit=2)
    follower.handle_append_entries("n1", heartbeat)
    assert follower.commit_index == 1
    assert follower.store == {"x": 1}
    # An older heartbeat arriving later cannot undo an applied write.
    delayed = AppendEntries(term=2, leader_id="n1", prev_log_index=0,
                            prev_log_term=0, entries=[], leader_commit=0)
    follower.handle_append_entries("n1", delayed)
    assert follower.commit_index == follower.last_applied == 1
    assert follower.store == {"x": 1}


def test_metadata_waits_for_commit() -> None:
    sim = fast_cluster()
    run_until(sim, lambda: len(leaders(sim)) == 1)
    leader = sim[leaders(sim)[0]]
    task = {"worker": "A"}
    index = leader.client_put("task", task)
    assert leader.client_get("task") is None
    run_until(sim, lambda: leader.last_applied == index)
    assert leader.commit_index == index
    assert sum(n.log == leader.log for n in sim.nodes.values()) >= 2

    # Changing a client's copy must never change a committed command.
    task["worker"] = "B"
    result = leader.client_get("task")
    assert result == {"worker": "A"}
    result["worker"] = "C"
    assert leader.store == {"task": {"worker": "A"}}


def test_quorum_loss_and_leader_replacement() -> None:
    """The minority cannot confirm requests, even when it still sees a leader."""
    sim = fast_cluster()
    sim["n1"].start_election()
    run_until(sim, lambda: leaders(sim) == ["n1"])
    old = sim["n1"]
    initial = old.client_put("owner", "A")
    run_until(sim, lambda: all(n.last_applied == initial for n in sim.nodes.values()))

    cut = partition({"n1"})
    sim.add_rule(cut)
    pending = old.client_put("owner", "lost")
    sim.run_until(sim.scheduler.now_ms() + 200)
    assert old.commit_index == initial < pending
    assert old.client_get("owner") == "A"

    run_until(sim, lambda: len(leaders(sim)) == 2)
    new = next(sim[n] for n in leaders(sim) if n != "n1")
    assert new.term > old.term
    barrier = new.client_put(None, None)
    run_until(sim, lambda: new.last_applied == barrier)
    assert new.client_get("owner") == "A"
    write = new.client_put("owner", "B")
    run_until(sim, lambda: new.last_applied == write)
    assert new.client_get("owner") == "B"

    # A local read is stale. The isolated leader cannot confirm a fresh read.
    read = old.client_put(None, None)
    sim.run_until(sim.scheduler.now_ms() + 200)
    assert old.last_applied < read
    assert old.client_get("owner") == "A"

    # After healing, the same index holds the new leader's write, not the no-op.
    assert read == write
    sim.remove_rule(cut)
    run_until(sim, lambda: all(n.client_get("owner") == "B" for n in sim.nodes.values()))
    assert old.role == "follower"
    assert all(n.log == new.log for n in sim.nodes.values())
    with assert_raises(NotLeaderError):
        old.client_put("owner", "rejected")


def main() -> None:
    test_vote_rules()
    test_election_commits_on_every_node()
    test_divergent_log_is_replaced()
    test_single_node()
    test_step_down_and_catch_up()
    test_follower_only_applies_matching_prefix()
    test_metadata_waits_for_commit()
    test_quorum_loss_and_leader_replacement()
    print("All Raft tests passed")


if __name__ == "__main__":
    main()
