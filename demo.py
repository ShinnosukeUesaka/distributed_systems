"""Run python3 demo.py or python3 demo.py leader --watch."""

import argparse

from examples import cluster, crash, leader, run_until
from query import SLOW_SCAN_MS, WORKERS, Purchases, QueryCoordinator, Worker, results

STEP_MS = 50
SCENARIOS = ("normal", "worker", "leader", "coordinator", "quorum", "late")


class Demo:
    """The driver controls time and faults. The coordinator assigns work."""

    def __init__(self, data: Purchases, seed: int = 0):
        self.sim = cluster(3, seed)
        self.workers = {name: Worker(self.sim, name, data) for name in WORKERS}
        run_until(self.sim, lambda: leader(self.sim) is not None)
        self.start = self.sim.scheduler.now_ms()
        self.tasks = 12
        self.coordinator = QueryCoordinator(self.sim)
        self.coordinator.start(len(data.cents), self.tasks)
        self.cut = None

    @property
    def elapsed(self):
        return self.sim.scheduler.now_ms() - self.start

    def coordinate(self):
        if self.coordinator:
            self.coordinator.coordinate()

    def crash_coordinator(self):
        self.sim.network.register("coordinator", lambda msg: None)
        self.coordinator = None

    def restart_coordinator(self):
        if self.coordinator is None:
            self.coordinator = QueryCoordinator(self.sim)

    def answer(self):
        return self.coordinator.answer() if self.coordinator else None

    def step(self):
        self.coordinate()
        self.sim.run_until(self.sim.scheduler.now_ms() + STEP_MS)

    def toggle_quorum(self):
        # Block Raft traffic while still letting workers return their results.
        if self.cut is None:
            def cut(frm, to, deliveries, rng):
                if frm in self.sim.nodes and to in self.sim.nodes:
                    return []
                return deliveries

            self.cut = cut
            self.sim.add_rule(cut)
        else:
            self.sim.remove_rule(self.cut)
            self.cut = None

    def status(self):
        node = leader(self.sim)
        name = node.node_id if node else "electing"
        # Display progress already observed even during an election.
        done = max(len(results(n.store)) for n in self.sim.nodes.values())
        workers = []
        for worker_id, w in self.workers.items():
            job = w.running
            state = "offline" if not w.alive else "idle"
            if w.alive and job:
                state = f"{job['task']} (try {job['attempt']})"
            workers.append(f"{worker_id} {state:<16}")
        network = "  [Raft disconnected]" if self.cut else ""
        state = "online" if self.coordinator else "offline"
        return f"leader {name:<8} coordinator {state}  {done:2}/{self.tasks} committed   " + "  ".join(workers) + network

    def inject(self, scenario, node):
        if scenario == "worker":
            self.workers["B"].alive = False
        elif scenario == "leader":
            crash(self.sim, node.node_id)
        elif scenario == "coordinator":
            self.crash_coordinator()
            self.sim.scheduler.call_later(1_000, self.restart_coordinator)
        elif scenario == "quorum":
            self.toggle_quorum()
            self.sim.scheduler.call_later(3_000, self.toggle_quorum)
        elif scenario == "late":
            self.workers["B"].scan_ms = SLOW_SCAN_MS

    def run(self, scenario="normal", watch=False):
        injected = False
        previous = None
        pause_at = 0
        while self.elapsed < 60_000:
            node = leader(self.sim)
            answer = self.answer()
            if watch:
                status = self.status()
                if status != previous:
                    print(f"{self.elapsed:5} ms   {status}")
                    previous = status
            if answer is not None:
                return answer

            if scenario == "interactive" and self.elapsed >= pause_at:
                print(f"{self.elapsed} ms   {self.status()}")
                action = input("Enter advances 250 ms · worker / leader / coordinator / quorum / late / run > ").strip()
                if action == "run":
                    pause_at = 60_000
                elif action == "":
                    pause_at = self.elapsed + 250
                elif action in SCENARIOS and action != "normal" and not injected and node:
                    self.inject(action, node)
                    injected = True
                else:
                    print("Choose one fault per run while a leader is available.")
                    continue
            elif scenario in SCENARIOS and not injected and node and len(results(node.store)) >= 3:
                # Crash B during a scan so another worker must finish that range.
                if scenario != "worker" or self.workers["B"].running:
                    self.inject(scenario, node)
                    injected = True
            self.step()
        raise TimeoutError("Query unfinished after 60 simulated seconds")


def main():
    parser = argparse.ArgumentParser(description="Sum purchases in Germany on three replicas.")
    parser.add_argument("scenario", choices=(*SCENARIOS, "all", "interactive"), nargs="?", default="all")
    parser.add_argument("--watch", action="store_true", help="print changes in worker and leader state")
    args = parser.parse_args()
    data = Purchases.generate()
    reference = data.reference_total()
    print(f"Germany · {len(data.cents):,} purchases · local answer €{reference / 100:,.2f}")
    for scenario in SCENARIOS if args.scenario == "all" else [args.scenario]:
        demo = Demo(data)
        total = demo.run(scenario, args.watch)
        scans = sum(w.scans for w in demo.workers.values())
        if total != reference:
            raise AssertionError(f"{scenario} returned {total} cents, expected {reference}")
        print(f"{scenario:<8} {demo.elapsed:5} ms   {scans} scans   {demo.tasks} counted   €{total / 100:,.2f} ✓")


if __name__ == "__main__":
    main()
