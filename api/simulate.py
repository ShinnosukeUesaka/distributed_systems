"""Stateless replay. A list of user actions determines the whole simulation."""

import json
from http.server import BaseHTTPRequestHandler

from demo import STEP_MS, Demo
from examples import crash, leader
from query import SCAN_MS, SLOW_SCAN_MS, WORKERS, Purchases

DATA = Purchases.generate()
REFERENCE = DATA.reference_total()
MAX_STEPS = 20_000 // STEP_MS


def sample_times(demo):
    """Keep the CLI's 50 ms scheduling cadence, pausing also at election events."""
    sim = demo.sim
    yield
    for _ in range(MAX_STEPS):
        demo.coordinate()
        end = sim.scheduler.now_ms() + STEP_MS
        while (pending := sim.peek()) and pending.due_ms < end:
            step = sim.step()
            if any((e.kind == "timer_fired" and e.text == "start_election") or
                   (e.kind == "deliver" and e.msg["type"] in ("request_vote", "request_vote_response"))
                   for e in step.events):
                yield
        sim.run_until(end)
        yield


def replay(actions):
    if not isinstance(actions, list) or len(actions) > 64:
        raise ValueError("Reset to start a new experiment.")
    demo = Demo(DATA)
    sim = demo.sim
    frames, events = [], []
    # Many frames share the same data. Keep a snapshot only when a node changes.
    snapshots, latest = [], {}
    deadlines, durations = {}, {}
    trace_cursor = 0
    previous, running = {}, {}
    last_leader = None
    cursor = 0

    def note(message, kind="info"):
        events.append([step, message, kind])

    def node_frame(name, node):
        state = dict(log=[vars(entry) for entry in node.log], store=node.store.copy(),
                     applied=node.last_applied)
        if name not in latest or snapshots[latest[name]] != state:
            latest[name] = len(snapshots)
            snapshots.append(state)
        return dict(role=node.role, term=node.term, index=node.commit_index,
                    alive=name not in getattr(sim, "crashed", set()),
                    votedFor=node.voted_for, snapshot=latest[name],
                    timeout=None if node.role == "leader" else deadlines.get(name),
                    duration=durations.get(name))

    for step, _ in enumerate(sample_times(demo)):
        election = None
        # Use the timers and packets from Raft itself, including votes that
        # happen entirely between two 50 ms samples.
        trace = sim.scheduler.trace.events
        for event in trace[trace_cursor:]:
            if event.kind == "timer_set" and event.text == "start_election":
                deadlines[event.node] = event.due_ms - demo.start
                durations[event.node] = event.due_ms - event.t_ms
            if step == 0:
                continue
            if event.kind == "timer_fired" and event.text == "start_election":
                election = dict(stage="request", sender=event.node,
                                text=f"{event.node} timed out and voted for itself. Requesting votes.")
            if event.kind == "send" and event.msg["type"] == "request_vote_response":
                decision = "voted for" if event.msg["vote_granted"] else "denied a vote to"
                election = dict(stage="reply", sender=event.frm, target=event.to,
                                text=f"{event.frm} {decision} {event.to} in term {event.msg['term']}")
        trace_cursor = len(trace)
        if election:
            note(election["text"])
        while cursor < len(actions) and actions[cursor][0] == step:
            _, action, name = actions[cursor]
            cursor += 1
            if action == "cut":
                demo.toggle_quorum()
                if demo.cut:
                    note("Raft links disconnected", "fault")
                else:
                    note("Raft links restored")
            elif name == "coordinator" and action == "crash" and demo.coordinator:
                demo.crash_coordinator()
                note("Coordinator crashed. Raft keeps the committed tasks.", "fault")
            elif name == "coordinator" and action == "restart" and not demo.coordinator:
                demo.restart_coordinator()
                note("Coordinator restarted and requested committed state")
            elif action == "crash" and name in sim.nodes:
                crash(sim, name)
                note(f"{name} crashed", "fault")
            elif action == "crash" and name in WORKERS:
                demo.workers[name].alive = False
                note(f"Worker {name} crashed", "fault")
            elif action == "slow" and name in WORKERS:
                worker = demo.workers[name]
                worker.scan_ms = SLOW_SCAN_MS if worker.scan_ms == SCAN_MS else SCAN_MS
                note(f"Worker {name} will take {worker.scan_ms} ms per new scan")
            else:
                raise ValueError("Unknown fault")

        boss = leader(sim)
        current = boss.node_id if boss else None
        if current != last_leader:
            note(f"{current} elected leader in term {boss.term}" if boss else "Waiting for a new leader")
            if current and step:
                election = dict(stage="win", sender=current,
                                text=f"{current} won term {boss.term} with {len(boss.votes)+1} of 3 votes")
            last_leader = current
        if step == 0:
            note("Query committed to the Raft log")

        # An observer may see a commit before every follower learns of it.
        # Keep that progress visible even if the original leader crashes.
        observed = max(sim.nodes.values(), key=lambda n: n.last_applied)
        tasks = [observed.store.get(f"task-{i}") for i in range(demo.tasks)]
        for i, task in enumerate(tasks):
            if task is None or previous.get(i) == task:
                continue
            previous[i] = task
            name = task["worker"]
            if task["total"] is not None:
                note(f"Task {i} committed from {name}", "commit")
            elif task["attempt"] > 1:
                note(f"Task {i} reassigned to {name} · try {task['attempt']}", "fault")
            else:
                note(f"Task {i} assigned to {name}")

        workers = {}
        for name, worker in demo.workers.items():
            job = worker.running if worker.alive else None
            if job is None:
                running.pop(name, None)
            elif name not in running or running[name][0] is not job:
                running[name] = (job, demo.elapsed, worker.scan_ms)
            workers[name] = dict(alive=worker.alive, scans=worker.scans, slow=worker.scan_ms > SCAN_MS,
                                 task=int(job["task"][5:]) if job else None,
                                 progress=(demo.elapsed - running[name][1]) / running[name][2] if job else 0)

        nodes = {name: node_frame(name, node) for name, node in sim.nodes.items()}
        coord = demo.coordinator
        answer = demo.answer()
        done = answer is not None
        coordinator = dict(alive=coord is not None, queued=len(coord.replies) if coord else 0,
                           ready=bool(coord and coord.ready))
        frames.append(dict(ms=demo.elapsed, nodes=nodes, workers=workers, tasks=tasks,
                           coordinator=coordinator, answer=answer, cut=bool(demo.cut),
                           leader=current, done=done, election=election))
        if done:
            note("Coordinator returned the sum of 12 committed results", "commit")
            break
    if cursor != len(actions):
        raise ValueError("Action outside the simulation")
    return dict(frames=frames, events=events, snapshots=snapshots,
                reference=REFERENCE, rows=len(DATA.cents))


class handler(BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 8192:
                raise ValueError("Invalid request size")
            result = replay(json.loads(self.rfile.read(size)))
        except (ValueError, KeyError, TypeError, IndexError):
            self.send_error(400, "Invalid simulation actions")
            return
        body = json.dumps(result, separators=(",", ":")).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)
