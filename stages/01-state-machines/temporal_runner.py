import argparse
import asyncio
import json

from temporalio.client import Client
from temporalio.worker import Worker

from temporal_workflow import (
    TASK_QUEUE,
    AgentWorkflow,
    DraftInput,
    draft_activity,
    publish_activity,
    verify_activity,
)


async def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("worker")
    p_start = sub.add_parser("start")
    p_start.add_argument("workflow_id")
    p_start.add_argument("--task", default="write a haiku about state machines")
    p_start.add_argument("--max_attempts", type=int, default=3)
    p_decide = sub.add_parser("decide")
    p_decide.add_argument("workflow_id")
    p_decide.add_argument("--decision", choices=["approve", "reject"], required=True)
    p_status = sub.add_parser("status")
    p_status.add_argument("workflow_id")
    args = parser.parse_args()

    client = await Client.connect("localhost:7233")

    if args.cmd == "worker":
        await Worker(
            client,
            task_queue=TASK_QUEUE,
            workflows=[AgentWorkflow],
            activities=[draft_activity, verify_activity, publish_activity],
        ).run()
    elif args.cmd == "start":
        await client.start_workflow(
            AgentWorkflow.run,
            DraftInput(
                workflow_id=args.workflow_id,
                task=args.task,
                max_attempts=args.max_attempts,
            ),
            id=args.workflow_id,
            task_queue=TASK_QUEUE,
        )
        print(f"Started {args.workflow_id}")
    else:
        handle = client.get_workflow_handle(args.workflow_id)
        if args.cmd == "decide":
            await handle.signal(AgentWorkflow.submit_decision, args.decision)
            print(f"Sent {args.decision}")
        else:
            print(
                json.dumps(
                    await handle.query(AgentWorkflow.get_status),
                    indent=2,
                )
            )


if __name__ == "__main__":
    asyncio.run(main())
