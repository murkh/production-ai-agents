# Stage 01: State Machines

This stage builds the same agent loop three ways. Each version adds one production concern:

```
draft ──► verify ──┬── approved ──► [human approval] ──► publish
  ▲                │                     │
  └── not approved ┘◄──── reject ────────┘
```

- **draft**: writes draft `vN` of the task.
- **verify**: approves once `attempts >= 2`. It sleeps 5 s so you have time to Ctrl+C and test resume.
- **publish**: idempotent. It records `<id>:publish:v<N>` in `checkpoints/published_keys.json`, so a replay prints `SKIPPED DUPLICATE` instead of publishing twice.
- **max_attempts** (default 3): the run fails once this many attempts have been used up.

| File | Approach | Durability | Human-in-the-loop |
|------|----------|------------|-------------------|
| `raw_fsm.py` | Hand-rolled FSM: `NODES` and `EDGES` dicts | JSON checkpoint per thread in `checkpoints/`, written atomically with `os.replace` | No |
| `lg_agent.py` | LangGraph `StateGraph` | `AsyncPostgresSaver` (Postgres) | Yes, through `interrupt()` and `Command(resume=...)` |
| `temporal_workflow.py` | Temporal workflow and activities | Temporal event history | Yes, through a `submit_decision` signal; read state with the `get_status` query |
| `temporal_runner.py` | CLI for the Temporal version: worker, start, decide, status | n/a | n/a |

## Prerequisites

- Python 3.14+ and [uv](https://docs.astral.sh/uv/)
- Docker (only for `lg_agent.py` and the Temporal version)

Run every command from this folder (`stages/01-state-machines/`). The `checkpoints/` paths and the `temporal_workflow` import are relative to it.

```bash
uv sync
```

Start the stage's services from the repo root:

```bash
docker compose --profile stage-1 up -d
```

- Postgres: `localhost:5433` (user, password and database: `agent` / `agent` / `agents`)
- Temporal gRPC: `localhost:7233`
- Temporal Web UI: http://localhost:8233

## 1. Raw FSM: `raw_fsm.py`

```bash
uv run python raw_fsm.py thread-1
```

To test resume, press Ctrl+C during a `verify` step, then run the same command again. It prints `Resuming thread thread-1 from node: ...`. A thread that has already finished does not publish again because the ledger blocks it.

## 2. LangGraph and Postgres: `lg_agent.py`

```bash
export DATABASE_URL=postgresql://agent:agent@localhost:5433/agents
# PowerShell: $env:DATABASE_URL = "postgresql://agent:agent@localhost:5433/agents"

uv run python lg_agent.py start t1                       # runs until it pauses for approval
uv run python lg_agent.py resume t1 --decision reject   # sends it back to draft
uv run python lg_agent.py resume t1 --decision approve  # publishes
```

Running `start` again on a thread that was interrupted picks it up from the last checkpoint. On a finished thread it prints `Thread already completed`.

## 3. Temporal: `temporal_workflow.py` and `temporal_runner.py`

Use two terminals:

```bash
# terminal 1
uv run python temporal_runner.py worker

# terminal 2
uv run python temporal_runner.py start wf-1 --task "write a haiku" --max_attempts 3
uv run python temporal_runner.py status wf-1
uv run python temporal_runner.py decide wf-1 --decision approve
```

To test durability, kill the worker during a `verify` activity and start it again. The workflow replays from history and continues. You can follow each step in the Web UI.

## Resetting

```bash
rm -rf checkpoints/          # raw FSM state and the publish ledger
docker compose down -v       # from the repo root: wipes Postgres; Temporal dev state is in-memory
```
