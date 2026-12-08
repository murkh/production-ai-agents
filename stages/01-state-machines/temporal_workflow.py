import asyncio
import json
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

from temporalio import activity, workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

TASK_QUEUE = "agent-queue"
ACT_TIMEOUT = timedelta(seconds=10)

CHECKPOINT_DIR = Path("checkpoints")
PUBLISHED_LEDGER = Path("checkpoints/published_keys.json")


@dataclass(kw_only=True)
class MustHave:
    workflow_id: str
    attempts: int = 0
    max_attempts: int = 3


@dataclass
class DraftInput(MustHave):
    task: str


@dataclass
class VerifyInput(MustHave):
    pass


@dataclass
class PublishInput(MustHave):
    draft: str | None = None


@activity.defn
async def draft_activity(args: DraftInput) -> dict[str, Any]:
    next_attempt = args.attempts + 1
    return {
        "attempts": next_attempt,
        "draft": f"draft v{next_attempt} of: {args.task}",
        "logs": [f"draft v{next_attempt}"],
    }


@activity.defn
async def verify_activity(args: VerifyInput) -> dict[str, Any]:
    await asyncio.sleep(5)  # window to Ctrl+C and test resume
    is_approved = args.attempts >= 2
    return {
        "approved": is_approved,
        "logs": [f"verify v{args.attempts}: approved={is_approved}"],
    }


@activity.defn
async def publish_activity(args: PublishInput) -> dict[str, Any]:
    idem_key = f"{args.workflow_id}:publish:v{args.attempts}"

    PUBLISHED_LEDGER.parent.mkdir(parents=True, exist_ok=True)
    seen = (
        set(json.loads(PUBLISHED_LEDGER.read_text()))
        if PUBLISHED_LEDGER.exists()
        else set()
    )

    if idem_key not in seen:
        print(f"PUBLISHED [{idem_key}]: {args.draft}")
        seen.add(idem_key)
        PUBLISHED_LEDGER.write_text(json.dumps(sorted(seen), indent=2))
    else:
        print(f"SKIPPED DUPLICATE [{idem_key}]")

    return {"logs": ["Published"]}


@workflow.defn
class AgentWorkflow:
    def __init__(self):
        self.decision: str | None = None
        self.current_draft: str = ""
        self.attempts: int = 0
        self.logs: list[str] = []

    @workflow.signal
    def submit_decision(self, decision: str) -> None:
        self.decision = decision

    @workflow.query
    def get_status(self) -> dict[str, Any]:
        return {
            "attempts": self.attempts,
            "decision": self.decision,
            "current_draft": self.current_draft,
            "logs": self.logs,
        }

    @workflow.run
    async def run(self, args: DraftInput) -> list[str]:
        wf_id = workflow.info().workflow_id

        while True:
            d = await workflow.execute_activity(
                draft_activity,
                DraftInput(
                    workflow_id=wf_id,
                    task=args.task,
                    attempts=self.attempts,
                    max_attempts=args.max_attempts,
                ),
                start_to_close_timeout=ACT_TIMEOUT,
                retry_policy=RetryPolicy(maximum_attempts=3),
            )
            self.attempts = d["attempts"]
            self.current_draft = d["draft"]
            self.logs += d["logs"]

            v = await workflow.execute_activity(
                verify_activity,
                VerifyInput(
                    workflow_id=wf_id,
                    attempts=self.attempts,
                    max_attempts=args.max_attempts,
                ),
                start_to_close_timeout=ACT_TIMEOUT,
                retry_policy=RetryPolicy(maximum_attempts=3),
            )

            self.logs += v["logs"]

            if not v["approved"]:
                if self.attempts >= args.max_attempts:
                    raise ApplicationError(
                        f"verify failed after {self.attempts} attempts",
                        non_retryable=True,
                    )
                continue

            try:
                await workflow.wait_condition(
                    lambda: self.decision is not None,
                    timeout=timedelta(seconds=60),  # 3 days in prod
                )
            except TimeoutError:
                raise ApplicationError("Approval timed out", non_retryable=True)

            decision, self.decision = self.decision, None
            self.logs.append(f"human:{decision}")

            if decision == "approve":
                break

            if self.attempts >= args.max_attempts:
                raise ApplicationError("Too many attempts", non_retryable=True)

        p = await workflow.execute_activity(
            publish_activity,
            PublishInput(
                workflow_id=wf_id,
                attempts=self.attempts,
                max_attempts=args.max_attempts,
                draft=self.current_draft,
            ),
            start_to_close_timeout=ACT_TIMEOUT,
            retry_policy=RetryPolicy(maximum_attempts=3),
        )

        self.logs += p["logs"]
        return self.logs
