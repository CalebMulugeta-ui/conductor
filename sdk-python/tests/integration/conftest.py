"""Integration tests run against an engine started with Docker Compose (see README):

    ./mvnw clean package -DskipTests
    docker compose -f deploy/docker-compose.yml --profile engine up -d --build --wait

Without a reachable engine these tests are skipped, unless CONDUCTOR_REQUIRE_ENGINE=1 (CI), where a missing
engine is a failure: a test suite that silently skips proves nothing.
"""
import contextlib
import os
import urllib.request
import uuid

import pytest

from conductor import Client, Worker

REST_URL = os.environ.get("CONDUCTOR_REST_URL", "http://localhost:8080")
GRPC_TARGET = os.environ.get("CONDUCTOR_GRPC_TARGET", "localhost:9090")


def _engine_up() -> bool:
    try:
        with urllib.request.urlopen(REST_URL + "/actuator/health", timeout=2) as response:
            return response.status == 200
    except OSError:
        return False


def pytest_collection_modifyitems(config, items):
    for item in items:
        if "tests" in item.path.parts and "integration" in item.path.parts:
            item.add_marker(pytest.mark.integration)


@pytest.fixture(scope="session", autouse=True)
def engine():
    if not _engine_up():
        if os.environ.get("CONDUCTOR_REQUIRE_ENGINE") == "1":
            pytest.fail(f"no engine at {REST_URL} (CONDUCTOR_REQUIRE_ENGINE=1)")
        pytest.skip(f"no engine at {REST_URL}; start it with docker compose --profile engine")


@pytest.fixture
def client() -> Client:
    return Client(REST_URL)


@pytest.fixture
def task_queue() -> str:
    """A fresh queue per test, so tests never pick up each other's tasks."""
    return f"py-{uuid.uuid4()}"


@pytest.fixture
def worker(task_queue):
    """worker(workflows=[...], activities=[...]) starts a worker; all are shut down after the test."""
    with contextlib.ExitStack() as stack:
        def start(**kwargs) -> Worker:
            return stack.enter_context(Worker(task_queue, target=GRPC_TARGET, **kwargs))
        yield start


def event_types(client: Client, workflow_id: str) -> list[str]:
    return [e["eventType"] for e in client.history(workflow_id)]
