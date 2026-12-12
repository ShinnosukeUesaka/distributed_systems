"""Three Raft stories to watch in the visualizer: replication, healing a follower, and a leader crash.

    python visualization.py     # they appear under "Examples", above the tests
    python examples.py          # or just run them

Each example drives a simulated cluster of main.py's RaftNode. The only scripted actions are the
ones a client or an operator would take: write a value, cut a node off the network, crash a node.
Elections, heartbeats, replication and commits all happen on their own.
"""

import functools
from typing import Callable

from dslabs import Cluster, partition
from main import RaftNode


# --- helpers -------------------------------------------------------------------------


def cluster(n: int = 3, seed: int = 0, latency_ms: tuple[int, int] = (30, 80)) -> Cluster:
    """Create a deterministic Raft cluster."""
    return Cluster(functools.partial(RaftNode, seed=seed), n, seed=seed, latency_ms=latency_ms)


def run_until(sim: Cluster, ready: Callable[[], bool], limit_ms: int = 30_000) -> None:
    """Run events until ready, with a timeout relative to the current clock."""
    deadline = sim.scheduler.now_ms() + limit_ms
    while not ready():
        event = sim.peek()
        if event is None or event.due_ms > deadline:
            raise AssertionError(f"not ready by {deadline} ms")
        sim.step()


def wait(sim: Cluster, ms: int) -> None:
    """Let ``ms`` of simulated time pass."""
    sim.run_until(sim.scheduler.now_ms() + ms)


def leader(sim: Cluster) -> RaftNode | None:
    """The leader of the newest term among the running nodes, or None while there is none."""
    crashed = getattr(sim, "crashed", set())
    leaders = [n for nid, n in sim.nodes.items() if n.role == "leader" and nid not in crashed]
    return max(leaders, key=lambda n: n.term, default=None)


def everyone_has(sim: Cluster, key: str, value, but: str | None = None) -> bool:
    """Every running node (except ``but``) has applied ``key = value``."""
    skip = getattr(sim, "crashed", set()) | {but}
    return all(v == value for nid, v in sim.values(key).items() if nid not in skip)


class _Off:
    """What a crashed node is left with: a network card and a clock that do nothing."""

    def send(self, to: str, msg: dict) -> None:
        pass

    def note(self, text: str) -> None:
        pass

    def call_later(self, ms: int, cb: Callable[[], None]) -> Callable[[], None]:
        return lambda: None

    def now_ms(self) -> int:
        return 0


def crash(sim: Cluster, nid: str) -> None:
    """Stop ``nid`` for good: it sends nothing, its timers stop, and every message to it is lost."""
    node = sim.nodes[nid]
    if node._election is not None:
        node._election()  # its election timer will never fire
    node.transport = node.scheduler = _Off()
    sim.network.register(nid, lambda msg: None)  # whatever is already on its way arrives at a dead node

    def rule(frm, to, deliveries, rng):
        return [] if to == nid else deliveries

    rule.__name__ = f"crash({nid})"  # the visualizer greys out nodes named in a crash(...) rule
    sim.add_rule(rule)
    sim.crashed = getattr(sim, "crashed", set()) | {nid}


# --- the examples ----------------------------------------------------------------------


def example_replication() -> None:
    """A client writes three values to the leader, and every node ends up with them.

    Each write goes into the leader's log first (dashed: not committed yet). AppendEntries carries it
    to the followers, and once a majority holds it the leader commits it (solid) and applies it to
    its store. The followers commit it when the next message from the leader carries the new commit
    index.
    """
    sim = cluster(3)
    run_until(sim, lambda: leader(sim) is not None)  # the first election happens by itself
    wait(sim, 300)  # let the new leader's first heartbeats land
    boss = leader(sim).node_id

    sim.put(boss, "x", 1)
    run_until(sim, lambda: everyone_has(sim, "x", 1))

    sim.put(boss, "y", 2)
    sim.put(boss, "z", 3)
    run_until(sim, lambda: everyone_has(sim, "z", 3))
    assert all(len(n.log) == 3 for n in sim.nodes.values())


def example_healing() -> None:
    """A follower misses writes while it is cut off, and the leader fills in the gap afterwards.

    While cut off, the follower's election timer keeps running out, so it campaigns in terms nobody
    hears. When the network heals, its higher term forces a new election, which it cannot win because
    its log is behind. The new leader does not know how far the follower got, so it first sends only
    what comes after its own last entry. The follower rejects that (it lacks the entries before it),
    the leader steps back, and sends the older entries the follower missed.
    """
    sim = cluster(3)
    run_until(sim, lambda: leader(sim) is not None)
    wait(sim, 300)
    boss = leader(sim).node_id
    sim.put(boss, "a", 1)
    run_until(sim, lambda: everyone_has(sim, "a", 1))

    lagger = next(nid for nid in sim.nodes if nid != boss)
    cut = partition({lagger})
    sim.add_rule(cut)  # lagger can neither send nor receive
    for key, value in [("b", 2), ("c", 3), ("d", 4)]:
        sim.put(boss, key, value)
    run_until(sim, lambda: everyone_has(sim, "d", 4, but=lagger))  # 2 of 3 is still a majority
    run_until(sim, lambda: sim.nodes[lagger].term > sim.nodes[boss].term)  # lagger times out, campaigns alone
    assert [e.key for e in sim.nodes[lagger].log] == ["a"]

    sim.remove_rule(cut)  # the network heals
    run_until(sim, lambda: everyone_has(sim, "d", 4))
    assert [e.key for e in sim.nodes[lagger].log] == ["a", "b", "c", "d"]


def example_leader_crash() -> None:
    """The leader crashes. The others notice the silence, elect a new leader and carry on.

    Heartbeats stop, so the followers' election timers run out. The first to time out becomes a
    candidate, moves to the next term and asks the others for votes. With 3 of 5 votes it becomes
    leader and starts sending heartbeats. Writes keep working, because 4 running nodes are still
    a majority of 5.
    """
    sim = cluster(5)
    run_until(sim, lambda: leader(sim) is not None)
    wait(sim, 300)
    old = leader(sim)
    sim.put(old.node_id, "x", 1)
    run_until(sim, lambda: everyone_has(sim, "x", 1))

    crash(sim, old.node_id)
    run_until(sim, lambda: leader(sim) is not None)
    new = leader(sim)
    assert new.term > old.term

    sim.put(new.node_id, "y", 2)
    run_until(sim, lambda: everyone_has(sim, "y", 2))


if __name__ == "__main__":
    for example in (example_replication, example_healing, example_leader_crash):
        example()
        print(f"ok: {example.__name__}")
