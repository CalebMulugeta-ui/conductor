"""A research agent with a human in the loop, written with the Conductor Python SDK.

    draft_report (LLM, slow, heartbeats)  ->  wait for a "review" signal (up to 24h)  ->  publish -> notify

Every arrow is a durable step: kill the worker at any point and a new one carries on from the last recorded
event. Approval can take a day; the engine holds that wait as a timer, not a running process. If notify
fails for good after publish succeeded, a saga takes the publication down again.
"""
from __future__ import annotations

import pathlib
from datetime import timedelta

from conductor import ActivityError, NonRetryableError, RetryPolicy, Saga, activity, workflow

from .llm import LLM

# The LLM step is slow and flaky, so it heartbeats: a dead worker is noticed in ~2s, not after the
# 10-minute start-to-close timeout. Retries back off from 1s.
DRAFT = {
    "start_to_close_timeout": timedelta(minutes=10),
    "heartbeat_timeout": timedelta(seconds=2),
    "retry_policy": RetryPolicy(initial_interval=timedelta(seconds=1), maximum_attempts=5),
}
STEP = {
    "start_to_close_timeout": timedelta(seconds=30),
    "retry_policy": RetryPolicy(initial_interval=timedelta(milliseconds=500), maximum_attempts=3),
}


@workflow.defn(name="ResearchAgent")
class ResearchAgent:
    async def run(self, request: dict):
        topic = request["topic"]
        draft = await workflow.execute_activity("draft_report", topic, **DRAFT)

        try:
            review = await workflow.wait_for_signal("review", timeout=request.get("review_timeout_seconds", 86_400))
        except TimeoutError:
            return {"status": "expired", "topic": topic}
        if not review.get("approved"):
            return {"status": "rejected", "topic": topic, "reviewer": review.get("reviewer"),
                    "notes": review.get("notes")}

        saga = Saga()
        try:
            published = await workflow.execute_activity("publish", draft, **STEP)
            saga.add_compensation("unpublish", published, **STEP)
            await workflow.execute_activity(
                "notify", {"topic": topic, "reviewer": review.get("reviewer"), "location": published["location"]},
                **STEP)
        except ActivityError as e:
            await saga.compensate()
            raise NonRetryableError("PublishFailed", str(e))
        return {"status": "published", "topic": topic, "reviewer": review.get("reviewer"),
                "location": published["location"]}


def make_activities(llm: LLM, output_dir: pathlib.Path, fail_notify: bool = False) -> list:
    """The activities, bound to an LLM backend and an output directory (the stand-in for a CMS)."""
    output_dir.mkdir(parents=True, exist_ok=True)

    @activity.defn(name="draft_report")
    def draft_report(topic: str) -> dict:
        return llm.draft(topic)

    @activity.defn(name="publish")
    def publish(draft: dict) -> dict:
        # Keyed by workflow id, so a retried publish overwrites instead of publishing twice (at-least-once).
        path = output_dir / f"{activity.info().workflow_id}.md"
        path.write_text(draft["markdown"], encoding="utf-8")
        return {"location": str(path)}

    @activity.defn(name="unpublish")
    def unpublish(published: dict) -> None:
        pathlib.Path(published["location"]).unlink(missing_ok=True)

    @activity.defn(name="notify")
    def notify(message: dict) -> None:
        if fail_notify:
            raise NonRetryableError("NotifyFailed", "the notification service rejected the message")
        with (output_dir / "notifications.log").open("a", encoding="utf-8") as log:
            log.write(f"{message['reviewer']} approved '{message['topic']}': {message['location']}\n")

    return [draft_report, publish, unpublish, notify]
