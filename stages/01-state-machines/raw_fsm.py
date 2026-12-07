import argparse
import asyncio
import json
import os
from dataclasses import asdict, dataclass
from pathlib import Path

CHECKPOINT_DIR = Path("checkpoints")


@dataclass
class AgentState:
    task: str
    draft: str
    attempts: int
    max_attempts: int
    approved: bool
    logs: list[str]


def save_checkpoint(thread_id: str, next_node: str, state: AgentState):
    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)

    checkpoint_path = CHECKPOINT_DIR / f"{thread_id}.json"
    temp_path = CHECKPOINT_DIR / f"{thread_id}.tmp"

    checkpoint = {"next_node": next_node, "state": asdict(state)}

    with open(temp_path, "w") as f:
        json.dump(checkpoint, f, indent=2)

        f.flush()
        os.fsync(f.fileno())
    os.replace(temp_path, checkpoint_path)


def load_checkpoint(thread_id: str):
    checkpoint_path = CHECKPOINT_DIR / f"{thread_id}.json"

    if not checkpoint_path.exists():
        return None

    with open(checkpoint_path, "r") as f:
        return json.load(f)


# Each node mutates state and returns the name of the next node.
async def draft_node(state: AgentState) -> str:
    state.attempts += 1
    state.draft = f"draft v{state.attempts} of: {state.task}"
    state.logs.append(f"draft v{state.attempts}")
    return "verify"


async def slow_verify_node(state: AgentState) -> str:
    await asyncio.sleep(5)  # window to Ctrl+C and test resume
    if state.attempts >= 2:
        state.approved = True

    if state.approved:
        return "publish"
    elif state.attempts >= state.max_attempts:
        raise RuntimeError("Max attempts exceeded")
    else:
        return "draft"


async def publish_node(state: AgentState) -> str:
    print(f"PUBLISHED: {state.draft}")
    state.logs.append("Published")
    return "END"


NODES = {"draft": draft_node, "verify": slow_verify_node, "publish": publish_node}


async def run(thread_id: str, initial_state: AgentState) -> AgentState:
    check = load_checkpoint(thread_id)

    if check:
        next_node = check["next_node"]
        state = AgentState(**check["state"])
        print(f"Resuming thread {thread_id} from node: {next_node}")

    else:
        next_node = "draft"
        state = initial_state
        print(f"Starting new thread: {thread_id}")

    while next_node != "END":
        print(f"-> {next_node}")
        next_node = await NODES[next_node](state)
        save_checkpoint(thread_id, next_node, state)

    return state


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Process some data.")

    parser.add_argument("data", help="The input command")

    args = parser.parse_args()
    final = asyncio.run(
        run(
            args.data or "thread-1",
            AgentState(
                task="write a blog post",
                draft="",
                attempts=0,
                max_attempts=3,
                approved=False,
                logs=[],
            ),
        )
    )
    assert final.approved and final.logs[-1] == "Published", final
    print(final.logs)
