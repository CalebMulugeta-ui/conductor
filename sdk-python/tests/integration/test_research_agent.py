"""The research agent demo, end to end. The kill tests run the worker as a separate process and hard-kill it
(no graceful shutdown, no chance to report), which is what a crash or an OOM kill looks like to the engine."""
import contextlib
import pathlib
import subprocess
import sys
import time

import pytest

from conductor import WorkflowFailedError
from examples.research_agent.agent import ResearchAgent, make_activities
from examples.research_agent.llm import SECTIONS, MockLLM

from conftest import GRPC_TARGET

SDK_ROOT = pathlib.Path(__file__).parents[2]


def wait_for(condition, what: str, timeout: float = 20) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.05)


def has_event(client, workflow_id: str, event_type: str) -> bool:
    return any(e["eventType"] == event_type for e in client.history(workflow_id))


def llm_calls(output_dir: pathlib.Path) -> list[tuple[int, int]]:
    """(attempt, section) for every section the mock LLM wrote."""
    log = output_dir / "llm-calls.log"
    if not log.exists():
        return []
    pairs = []
    for line in log.read_text("utf-8").splitlines():
        attempt, section = (int(part.split("=")[1]) for part in line.split())
        pairs.append((attempt, section))
    return pairs


@pytest.fixture
def worker_process(task_queue, tmp_path):
    """worker_process() starts `python -m examples.research_agent` as a child process; all are killed after."""
    processes = []

    def start() -> subprocess.Popen:
        log = (tmp_path / f"worker-{len(processes)}.log").open("w")
        process = subprocess.Popen(
            [sys.executable, "-m", "examples.research_agent", "--task-queue", task_queue, "--target", GRPC_TARGET,
             "--output-dir", str(tmp_path), "--mock-delay", "0.6"],
            cwd=SDK_ROOT, stdout=log, stderr=subprocess.STDOUT)
        processes.append(process)
        return process

    yield start
    for process in processes:
        with contextlib.suppress(ProcessLookupError):
            process.kill()
        process.wait(10)


def test_killing_the_worker_mid_draft_resumes_the_llm_step_from_its_last_checkpoint(
        client, task_queue, tmp_path, worker_process):
    first = worker_process()
    workflow_id = client.start_workflow("ResearchAgent", {"topic": "durable execution"}, task_queue=task_queue)
    wait_for(lambda: len(llm_calls(tmp_path)) >= 2, "two sections from the first attempt")
    first.kill()  # hard kill mid-draft: no heartbeat, no failure report
    first.wait(10)
    written_before_crash = len(llm_calls(tmp_path))

    worker_process()
    # The engine notices the silence after the 2s heartbeat timeout, retries, and the draft finishes.
    wait_for(lambda: has_event(client, workflow_id, "TimerStarted"), "the workflow to wait for review", timeout=30)

    calls = llm_calls(tmp_path)
    resumed = [section for attempt, section in calls if attempt == 2]
    assert resumed, f"no second attempt in {calls}"
    # It picked up from the checkpoint: at most the section that was being checkpointed at the moment of the
    # kill is written again, never the whole report.
    assert resumed[0] >= written_before_crash, calls
    assert resumed[-1] == len(SECTIONS)

    client.signal(workflow_id, "review", {"approved": True, "reviewer": "dana"})
    result = client.get_result(workflow_id, timeout=20)
    assert result["status"] == "published"
    assert pathlib.Path(result["location"]).read_text("utf-8").count("## ") == len(SECTIONS)


def test_killing_the_worker_while_it_waits_for_approval_never_reruns_the_llm(
        client, task_queue, tmp_path, worker_process):
    first = worker_process()
    workflow_id = client.start_workflow("ResearchAgent", {"topic": "durable execution"}, task_queue=task_queue)
    wait_for(lambda: has_event(client, workflow_id, "TimerStarted"), "the workflow to wait for review")
    first.kill()
    first.wait(10)

    # Approve while no worker is running at all: the signal is just an event in history.
    assert client.signal(workflow_id, "review", {"approved": True, "reviewer": "dana"})
    worker_process()

    result = client.get_result(workflow_id, timeout=20)
    assert result == {"status": "published", "topic": "durable execution", "reviewer": "dana",
                      "location": result["location"]}
    # The new worker rebuilt the workflow from history: the draft came from the recorded result.
    assert llm_calls(tmp_path) == [(1, n) for n in range(1, len(SECTIONS) + 1)]


def test_rejection_ends_the_workflow_without_publishing(client, worker, task_queue, tmp_path):
    worker(workflows=[ResearchAgent], activities=make_activities(MockLLM(delay=0.01), tmp_path))
    workflow_id = client.start_workflow("ResearchAgent", {"topic": "t"}, task_queue=task_queue)
    wait_for(lambda: has_event(client, workflow_id, "TimerStarted"), "the workflow to wait for review")
    client.signal(workflow_id, "review", {"approved": False, "reviewer": "lee", "notes": "needs sources"})

    assert client.get_result(workflow_id, timeout=15) == {
        "status": "rejected", "topic": "t", "reviewer": "lee", "notes": "needs sources"}
    assert not list(tmp_path.glob("*.md"))


def test_no_review_within_the_deadline_expires_the_request(client, worker, task_queue, tmp_path):
    worker(workflows=[ResearchAgent], activities=make_activities(MockLLM(delay=0.01), tmp_path))
    workflow_id = client.start_workflow("ResearchAgent", {"topic": "t", "review_timeout_seconds": 1},
                                        task_queue=task_queue)
    assert client.get_result(workflow_id, timeout=15) == {"status": "expired", "topic": "t"}


def test_a_failed_notification_takes_the_publication_down_again(client, worker, task_queue, tmp_path):
    worker(workflows=[ResearchAgent], activities=make_activities(MockLLM(delay=0.01), tmp_path, fail_notify=True))
    workflow_id = client.start_workflow("ResearchAgent", {"topic": "t"}, task_queue=task_queue)
    wait_for(lambda: has_event(client, workflow_id, "TimerStarted"), "the workflow to wait for review")
    client.signal(workflow_id, "review", {"approved": True, "reviewer": "dana"})

    with pytest.raises(WorkflowFailedError) as failed:
        client.get_result(workflow_id, timeout=15)
    assert failed.value.failure["type"] == "PublishFailed"
    scheduled = [e["attributes"]["activityType"] for e in client.history(workflow_id)
                 if e["eventType"] == "ActivityTaskScheduled"]
    assert scheduled == ["draft_report", "publish", "notify", "unpublish"]
    assert not list(tmp_path.glob("*.md")), "the saga should have removed the published report"
