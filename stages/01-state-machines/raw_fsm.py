import argparse
import asyncio
import json
import os
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any

CHECKPOINT_DIR = Path("checkpoints")
PUBLISHED_LEDGER = Path("checkpoints/published_keys.json")


@dataclass
class AgentState:
    thread_id: str
    task: str
    draft: str = ""
    attempts: int = 0
    max_attempts: int = 3
    approved: bool = False
    logs: tuple[str, ...] = ()


def apply_update(state: AgentState, update: dict[str, Any]) -> AgentState:
    new_logs = state.logs + tuple(update.pop("logs", ()))
    return replace(state, **update, logs=new_logs)


def save_checkpoint(thread_id: str, next_node: str, state: AgentState):
    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)
    checkpoint_path = CHECKPOINT_DIR / f"{thread_id}.json"
    temp_path = CHECKPOINT_DIR / f"{thread_id}.tmp"

    payload = {"next_node": next_node, "state": asdict(state)}

    with open(temp_path, "w") as f:
        json.dump(payload, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp_path, checkpoint_path)


def load_checkpoint(thread_id: str) -> tuple[str, AgentState] | None:
    checkpoint_path = CHECKPOINT_DIR / f"{thread_id}.json"

    if not checkpoint_path.exists():
        return None

    with open(checkpoint_path, "r") as f:
        data = json.load(f)
    raw = data["state"]
    raw["logs"] = tuple(raw["logs"])
    return data["next_node"], AgentState(**raw)


# Each node mutates state and returns the name of the next node.
async def draft_node(state: AgentState) -> dict[str, Any]:
    next_attempt = state.attempts + 1
    return {
        "attempts": next_attempt,
        "draft": f"draft v{next_attempt} of: {state.task}",
        "logs": [f"draft v{next_attempt}"],
    }


async def slow_verify_node(state: AgentState) -> dict[str, Any]:
    await asyncio.sleep(5)  # window to Ctrl+C and test resume
    is_approved = state.attempts >= 2
    return {
        "approved": is_approved,
        "logs": [f"verify v{state.attempts}: approved={is_approved}"],
    }


async def publish_node(state: AgentState) -> dict[str, Any]:
    idem_key = f"{state.thread_id}:publish:v{state.attempts}"

    PUBLISHED_LEDGER.parent.mkdir(parents=True, exist_ok=True)
    seen = (
        set(json.loads(PUBLISHED_LEDGER.read_text()))
        if PUBLISHED_LEDGER.exists()
        else set()
    )

    if idem_key not in seen:
        print(f"PUBLISHED [{idem_key}]: {state.draft}")
        seen.add(idem_key)
        PUBLISHED_LEDGER.write_text(json.dumps(sorted(seen), indent=2))
    else:
        print(f"SKIPPED DUPLICATE [{idem_key}]")

    return {"logs": ["Published"]}


def route_after_verify(state: AgentState) -> str:
    if state.approved:
        return "publish"
    if state.attempts >= state.max_attempts:
        raise RuntimeError(f"Max attempts ({state.max_attempts}) exceeded")
    return "draft"


NODES: dict[str, Callable] = {
    "draft": draft_node,
    "verify": slow_verify_node,
    "publish": publish_node,
}


EDGES: dict[str, str | Callable[[AgentState], str]] = {
    "draft": "verify",
    "verify": route_after_verify,
    "publish": "END",
}


async def run(thread_id: str, initial_state: AgentState) -> AgentState:
    loaded = load_checkpoint(thread_id)

    if loaded:
        next_node, state = loaded
        print(f"Resuming thread {thread_id} from node: {next_node}")
    else:
        next_node, state = "draft", initial_state
        print(f"Starting new thread: {thread_id}")

    while next_node != "END":
        print(f"-> {next_node}")
        update = await NODES[next_node](state)
        state = apply_update(state, update)

        edge = EDGES[next_node]
        next_node = edge(state) if callable(edge) else edge
        save_checkpoint(thread_id, next_node, state)

    return state


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Process some data.")

    parser.add_argument(
        "thread_id",
        nargs="?",
        default="thread-1",
        help="The input command",
    )

    args = parser.parse_args()
    final = asyncio.run(
        run(
            args.thread_id,
            AgentState(
                thread_id=args.thread_id,
                task="write a blog post",
            ),
        )
    )
    assert final.approved and final.logs[-1] == "Published", final
    print(final.logs)
