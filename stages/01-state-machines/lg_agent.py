import argparse
import asyncio
import json
import operator
import os
import sys
from pathlib import Path
from typing import Annotated, Any, Literal

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from typing_extensions import TypedDict

DB_URL = os.environ["DATABASE_URL"]
PUBLISHED_LEDGER = Path("checkpoints/published_keys.json")


class AgentState(TypedDict):
    task: str
    draft: str
    attempts: int
    max_attempts: int
    approved: bool
    human_decision: str
    logs: Annotated[list[str], operator.add]


async def draft(state: AgentState) -> dict[str, Any]:
    next_attempt = state.get("attempts") + 1
    return {
        "attempts": next_attempt,
        "draft": f"draft v{next_attempt} of: {state.get('task')}",
        "logs": [f"draft v{next_attempt}"],
    }


async def verify(state: AgentState) -> dict[str, Any]:
    await asyncio.sleep(5)  # window to Ctrl+C and test resume
    is_approved = state.get("attempts") >= 2
    return {
        "approved": is_approved,
        "logs": [f"verify v{state.get('attempts')}: approved={is_approved}"],
    }


async def publish(state: AgentState, config: RunnableConfig) -> dict[str, Any]:
    thread_id = config["configurable"]["thread_id"]  # pyright: ignore[reportTypedDictNotRequiredAccess]
    idem_key = f"{thread_id}:publish:v{state.get('attempts')}"

    PUBLISHED_LEDGER.parent.mkdir(parents=True, exist_ok=True)
    seen = (
        set(json.loads(PUBLISHED_LEDGER.read_text()))
        if PUBLISHED_LEDGER.exists()
        else set()
    )

    if idem_key not in seen:
        print(f"PUBLISHED [{idem_key}]: {state.get('draft')}")
        seen.add(idem_key)
        PUBLISHED_LEDGER.write_text(json.dumps(sorted(seen), indent=2))
    else:
        print(f"SKIPPED DUPLICATE [{idem_key}]")

    return {"logs": ["Published"]}


def approval_gate(state: AgentState):
    decision = interrupt({"draft": state["draft"], "attempts": state["attempts"]})
    return {"human_decision": decision, "logs": [f"human:{decision}"]}


def route_after_verify(state: AgentState) -> Literal["approval_gate", "draft"]:
    if state["approved"]:
        return "approval_gate"
    if state["attempts"] >= state["max_attempts"]:
        raise RuntimeError(f"verify failed after {state['attempts']} attempts")
    return "draft"


def route_after_approval(state: AgentState) -> Literal["publish", "draft"]:
    if (
        state["human_decision"] == "reject"
        and state["attempts"] >= state["max_attempts"]
    ):
        raise RuntimeError("Too many attempts")

    return "publish" if state["human_decision"] == "approve" else "draft"


def report(result: dict[str, Any]) -> None:
    if "__interrupt__" in result:
        print("PAUSED for approval:", result["__interrupt__"][0].value)
    else:
        print("DONE. logs:", result.get("logs"))


builder = StateGraph(AgentState)
builder.add_node("draft", draft)
builder.add_node("publish", publish)
builder.add_node("verify", verify)
builder.add_node("approval_gate", approval_gate)


builder.add_edge(START, "draft")
builder.add_edge("draft", "verify")
builder.add_conditional_edges("verify", route_after_verify)
builder.add_conditional_edges("approval_gate", route_after_approval)
builder.add_edge("publish", END)


async def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_start = sub.add_parser("start")
    p_start.add_argument("thread_id")
    p_start.add_argument("--task", default="write a haiku about state machines")
    p_start.add_argument("--max_attempts", type=int, default=3)

    p_resume = sub.add_parser("resume")
    p_resume.add_argument("thread_id")
    p_resume.add_argument("--decision", choices=["approve", "reject"], required=True)

    args = parser.parse_args()
    config: RunnableConfig = {
        "configurable": {
            "thread_id": args.thread_id,
        },
    }

    async with AsyncPostgresSaver.from_conn_string(DB_URL) as checkpointer:
        await checkpointer.setup()

        graph = builder.compile(checkpointer=checkpointer)

        if args.cmd == "start":
            snapshot = await graph.aget_state(config)
            if snapshot.next:
                print(f"Resuming {args.thread_id} as {snapshot.next}")
                result = await graph.ainvoke(None, config)
            elif snapshot.values and not snapshot.next:
                print("Thread already completed")
            else:
                result = await graph.ainvoke(
                    {
                        "task": args.task,
                        "draft": "",
                        "attempts": 0,
                        "max_attempts": args.max_attempts,
                        "approved": False,
                        "human_decision": "",
                        "logs": [],
                    },
                    config,
                )
        else:
            result = await graph.ainvoke(Command(resume=args.decision), config=config)

        report(result)


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.run(main(), loop_factory=asyncio.SelectorEventLoop)
    else:
        asyncio.run(main())
