# syntax=docker/dockerfile:1
# The research-agent demo worker (SPEC §7.5): the Python SDK plus examples/. It runs the mock LLM unless
# started with --llm claude, which also needs the claude extra and credentials (costs money; not built in).
#   docker build -f deploy/worker.Dockerfile -t conductor-worker .        (from the repo root)
FROM python:3.11-slim

# No .pyc files in the image, and logs reach `docker logs` / `kubectl logs` immediately.
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

RUN useradd --system --uid 10001 --create-home conductor
WORKDIR /app

# The package first (changes rarely), then the demo code. The otel extra lets the worker export spans
# when OTEL_EXPORTER_OTLP_ENDPOINT is set.
COPY sdk-python/pyproject.toml sdk-python/README.md ./
COPY sdk-python/src ./src
RUN pip install --no-cache-dir ".[otel]"
COPY sdk-python/examples ./examples

USER 10001
# The engine's gRPC address comes from CONDUCTOR_GRPC_TARGET; files go to a writable directory.
ENTRYPOINT ["python", "-m", "examples.research_agent", "--output-dir", "/tmp/demo-output"]
