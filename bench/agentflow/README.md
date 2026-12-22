# agentflow

An agent workflow orchestration platform with two interchangeable stores, PostgreSQL and Leader0, and
the benchmark that compares them.

A webhook opens a code-review workflow:
- **plan:** one agent splits the pull request into files.
- **review:** one agent per changed file.
- **triage:** one agent picks the findings worth fixing.
- **fix:** one agent per accepted finding; failed tests are retried.
- **verify:** one agent runs CI and posts the summary.

The agents are LLM loops with tools. The LLM is simulated: latencies, tokens and transcripts are
drawn from distributions, and tool results are real source code. Every step of every agent is
logged durably to its session.

| File | What |
|---|---|
| `src/model.rs` | The workflow, the agents, what they log, token prices |
| `src/backend/pg.rs` | The platform on PostgreSQL: a `SKIP LOCKED` queue, leases and a reaper, transactional fan-in, a row per transcript event |
| `src/backend/leader0.rs` | The platform on Leader0: queue shards read through reader groups, a stream per session, an event-sourced orchestrator with checkpoints on a compacted stream |
| `src/main.rs` | Workers, webhooks, live viewers; measurement |
| `scripts/pg.sh`, `scripts/leader0.sh` | A fresh PostgreSQL (`PG_REPLICA=1`: with a synchronous standby) or 3-node Leader0 cluster |
| `scripts/one.sh`, `scripts/suite.sh`, `scripts/fault.sh` | One run, the whole suite, the fault runs |
| `scripts/summary.py`, `scripts/project.py` | Tables, and the cost projection |

## Run

Build PostgreSQL 16 and `leader0-node` first (`cargo build --release -p leader0-cluster --bin leader0-node`
at the repository root), then build the platform:

```bash
cargo build --release
```

One workflow on each store, every agent's outcome printed:

```bash
scripts/pg.sh start && target/release/agentflow --backend postgres --workflows 1 --verbose
```

```bash
scripts/leader0.sh start && target/release/agentflow --backend leader0 --leader0-token $(cat /tmp/agentflow/leader0/token) --workflows 1 --verbose
```

The whole suite (about 45 minutes, about 40 GB of disk at its peak):

```bash
scripts/suite.sh
```

The tables and the cost projection:

```bash
python3 scripts/summary.py /tmp/agentflow/results.jsonl && python3 scripts/project.py /tmp/agentflow/results.jsonl
```

`WORK` sets where clusters and results live (`/tmp/agentflow` by default).
