"""One query per simulation. Sum purchases in Germany, in integer cents."""

import random
from dataclasses import dataclass

from dslabs import Cluster
from examples import leader, run_until

WORKERS = ("A", "B", "C")
COUNTRY = "Germany"
SCAN_MS = 700
SLOW_SCAN_MS = 2_500
TIMEOUT_MS = 1_500


@dataclass(frozen=True)
class Purchases:
    country: tuple[str, ...]
    cents: tuple[int, ...]

    @classmethod
    def generate(cls, rows: int = 1_000_000, seed: int = 0):
        rng = random.Random(seed)
        countries = rng.choices(["Germany", "France", "Japan", "Brazil"], k=rows)
        return cls(tuple(countries), tuple(rng.randrange(100, 20_001) for _ in range(rows)))

    def scan(self, start: int, stop: int, country: str) -> int:
        return sum(self.cents[i] for i in range(start, stop) if self.country[i] == country)

    def reference_total(self) -> int:
        """Check the distributed answer independently of the range calculations."""
        return sum(price for country, price in zip(self.country, self.cents) if country == COUNTRY)


class Worker:
    """A replica scans one range at a time. The scheduler models the scan cost."""

    def __init__(self, sim: Cluster, name: str, data: Purchases):
        # Copy the two columns once. Workers never fetch query rows over Raft.
        self.data = Purchases(tuple(iter(data.country)), tuple(iter(data.cents)))
        self.scheduler = sim.scheduler
        self.transport = sim.network.endpoint(name)
        sim.network.register(name, self.receive)
        self.scan_ms = SCAN_MS
        self.running = None
        self.alive = True
        self.scans = 0

    def receive(self, job: dict) -> None:
        if not self.alive or self.running is not None:
            return
        self.running = job
        self.scans += 1
        self.scheduler.call_later(self.scan_ms, self.finish)

    def finish(self) -> None:
        if not self.alive:
            return
        job = self.running
        self.running = None
        total = self.data.scan(job["start"], job["stop"], job["country"])
        self.transport.send(job["from"], {
            "type": "result", "task": job["task"], "attempt": job["attempt"], "total": total,
        })


def results(store: dict) -> dict[str, int]:
    return {key: value["total"] for key, value in store.items()
            if key.startswith("task-") and value["total"] is not None}


class QueryCoordinator:
    """Schedule work from the Raft leader's committed task records."""

    def __init__(self, sim: Cluster):
        self.sim = sim
        self.transport = sim.network.endpoint("coordinator")
        self.replies = []
        self.sent = set()
        sim.network.register("coordinator", self.replies.append)
        self.term = None
        self._connect()

    def _connect(self):
        self.leader = leader(self.sim)
        if self.leader and self.leader.term != self.term:
            # Confirm inherited writes before scheduling after a restart or election.
            self.term = self.leader.term
            self.leader.client_put(None, None)

    @property
    def ready(self) -> bool:
        """Only use this leader once it has applied every pending entry."""
        node = self.leader
        if node is None or node is not leader(self.sim) or node.term != self.term:
            return False
        return "query" in node.store and node.last_applied == len(node.log)

    def start(self, rows: int, tasks: int):
        self.leader.client_put("query", {"country": COUNTRY, "rows": rows, "tasks": tasks})
        run_until(self.sim, lambda: self.ready)

    def answer(self) -> int | None:
        if not self.ready:
            return None
        store = self.leader.store
        totals = results(store)
        if len(totals) == store["query"]["tasks"]:
            return sum(totals.values())
        return None

    def coordinate(self):
        self._connect()
        if not self.ready:
            return
        store = self.leader.store
        updates = self.accept_replies(store)
        self.assign_work(store, updates)
        for key, value in updates.items():
            self.leader.client_put(key, value)

    def accept_replies(self, store: dict) -> dict:
        # A reply and its duplicate can arrive before either has committed.
        # Keep at most one update per task in this batch.
        updates = {}
        for msg in self.replies:
            key = msg["task"]
            task = store.get(key)
            if (task and task["total"] is None and task["worker"] == msg["from"]
                    and task["attempt"] == msg["attempt"]):
                updates[key] = {**task, "total": msg["total"]}
        self.replies.clear()
        return updates

    def assign_work(self, store: dict, updates: dict) -> None:
        query = store["query"]
        now = self.sim.scheduler.now_ms()
        busy = set()
        waiting = []
        for i in range(query["tasks"]):
            key = f"task-{i}"
            task = store.get(key)
            if key in updates or (task and task["total"] is not None):
                continue

            if task and now < task["deadline"]:
                busy.add(task["worker"])
                self.dispatch(query, i, key, task)
            else:
                waiting.append((i, key, task["attempt"] + 1 if task else 1))

        # Start with round-robin ownership. On timeout, try another replica.
        for i, key, attempt in waiting:
            worker = WORKERS[(i + attempt - 1) % len(WORKERS)]
            if worker not in busy:
                busy.add(worker)
                updates[key] = {"worker": worker, "attempt": attempt,
                                "deadline": now + TIMEOUT_MS, "total": None}

    def dispatch(self, query: dict, i: int, key: str, task: dict) -> None:
        assignment = (key, task["attempt"])
        if assignment in self.sent:
            return
        self.sent.add(assignment)
        # Adjacent half-open ranges cover every row, including any remainder.
        self.transport.send(task["worker"], {
            "type": "scan", "task": key, "attempt": task["attempt"],
            "start": i * query["rows"] // query["tasks"],
            "stop": (i + 1) * query["rows"] // query["tasks"],
            "country": query["country"],
        })
