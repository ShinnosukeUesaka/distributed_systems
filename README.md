# Replica Lab

[Interactive simulator](https://replica-lab-raft.vercel.app/) · [Fault Tolerant Distributed Query — project report](https://replica-lab-raft.vercel.app/report)

Three workers have identical copies of a million purchases. They split one question into 12 scans. How much revenue came from Germany?

Try the same query twice. After three tasks turn green, crash the **query coordinator** and restart it one simulated second later. Then reset and crash the **Raft leader** at the same point. Watch the replies queue up during the election. What happens to those replies when the coordinator itself is down?

## Run locally

Use Python 3.10 or later. The simulator, UI server, and tests use the standard library. The dataset is generated locally from a fixed seed. From the directory containing `demo.py` and `serve.py`, run

```sh
python3 serve.py
```

Open [localhost:8765](http://127.0.0.1:8765). To choose another port use `python3 serve.py --port 8080`.

- **Run query** starts playback at quarter speed. Pause, advance to the next frame, or scrub the timeline. Frames are sampled every 50 simulated milliseconds and at election events. Injecting a new fault after rewinding replaces later actions.
- **Slow down elections** holds each vote request, reply and win for three seconds. The bars under followers show how much of their randomized timeout remains. Uncheck the option to use the selected speed throughout.
- **Slow** changes a worker's next scans from 700 to 2,500 ms. Click a numbered task to inspect its range, worker, and attempt.
- **Crash** stops a worker or Raft node until reset. Crashing the purple Raft leader triggers an election while the coordinator continues collecting replies.
- **Crash** on the coordinator discards its inbox and sent requests. **Restart** creates an empty coordinator that reads committed state through the current leader. Replies delivered during downtime are lost.
- **Data** pauses the simulation. Compare each node’s applied query, assignments, results and Raft log at that instant. An offline node shows its last state before crashing. The raw data includes deadlines in milliseconds on the simulator’s internal clock.
- **Disconnect Raft** cuts communication among the three voters. Workers can still send replies. Reconnect to restore quorum. Already-sent packets can arrive after the cut.
- **Reset** starts fresh. The browser caps a run at 20 simulated seconds. If two voters crash, reset to get a majority back.

## Reproduce the experiments

```sh
python3 demo.py                 # all six runs, checked against a local scan
python3 demo.py coordinator --watch  # crash and restart the coordinator
python3 demo.py leader --watch  # print each change during a leader crash
python3 demo.py interactive     # inject a fault from the terminal
python3 test_raft.py            # elections, replication, recovery, quorum and metadata
python3 test_query.py           # retries, duplicates, failures and the final sum
python3 test_lab.py             # browser replay, node inspection and coordinator restart
python3 examples.py             # three standalone Raft examples
python3 visualization.py        # separate HTML replay of the Raft examples and tests
```

Seed 0 on Python 3.14 produced **€25,184,911.63** in every scenario. The CLI injects a fault after the third committed result and waits for an active scan on B in the worker crash scenario. Manual timing can change the number of retries.

| Scenario | Simulated time | Scans started | Results counted |
| --- | ---: | ---: | ---: |
| Normal | 4,201 ms | 12 | 12 |
| Worker B crashes | 6,951 ms | 13 | 12 |
| Raft leader crashes | 6,001 ms | 12 | 12 |
| Coordinator down for 1 second | 7,101 ms | 16 | 12 |
| Raft disconnected for 3 seconds | 7,701 ms | 13 | 12 |
| Worker B slows down | 7,001 ms | 14 | 12 |

These times include registering the query and exclude the initial election. A single Python process models parallel scans using scheduled events. The sums use real generated values in integer cents. The timings depend on simulated network and scan delays and cannot measure database throughput.

## How it works

1. [demo.py](demo.py) creates three ordinary Raft nodes, a single independent query coordinator, and three workers. The coordinator registers the query through the leader.
2. [query.py](query.py) divides the table into disjoint row ranges. The coordinator submits each task’s owner, attempt and deadline to Raft and waits for commitment before dispatch. The rows stay with the workers.
3. Workers return subtotals directly to the coordinator. A timeout allows the coordinator to give another worker a new attempt. Only the current owner and attempt can fill an empty result slot. When all 12 slots are committed the coordinator returns their sum.
4. The coordinator talks directly to the Raft leader. After a restart or election, it asks the leader to commit an empty entry before reading the task records. It can then resume unfinished work.
5. [api/simulate.py](api/simulate.py) replays the user's timed actions through the Python simulator. [The browser](public/) plays the resulting frames. Each request is independent.

[main.py](main.py) implements Raft over [dslabs](dslabs/). `RaftNode.client_put()` returns a log index before replication finishes. The coordinator waits for the same leader to apply the entry in the same term. `Cluster.get()` inspects local state, which may be stale. Leader discovery and coordinator calls to Raft are direct simulator calls. Raft replication and worker messages use the simulated network. Raft state lives in memory. Only the coordinator can restart, and at most one coordinator runs at a time. One immutable dataset and one query per run keep the experiment small.

The design draws on [ClickHouse Parallel Replicas](https://clickhouse.com/blog/clickhouse-parallel-replicas) and [Raft](https://raft.github.io/raft.pdf). Replicating individual task assignments and subtotals through Raft is a design choice in this experiment. The SQL line in the UI describes the single operation implemented in Python.
