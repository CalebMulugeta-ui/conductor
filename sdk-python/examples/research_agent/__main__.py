"""Runs the research agent worker:  python -m examples.research_agent [--llm mock|claude]  (from sdk-python/).

Set OTEL_EXPORTER_OTLP_ENDPOINT (e.g. http://localhost:4318, the compose OTel Collector) to export the worker's
spans; needs the otel extra (pip install -e ".[otel]")."""
from __future__ import annotations

import argparse
import logging
import os
import pathlib
import signal

from conductor import Worker

from .agent import ResearchAgent, make_activities
from .llm import ClaudeLLM, MockLLM

log = logging.getLogger("examples.research_agent")


def configure_tracing():
    """Exports spans over OTLP if OTEL_EXPORTER_OTLP_ENDPOINT is set. Returns the provider (to flush on exit)."""
    if not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return None
    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError:
        log.warning("OTEL_EXPORTER_OTLP_ENDPOINT is set but the otel extra isn't installed: pip install -e \".[otel]\"")
        return None
    provider = TracerProvider(resource=Resource.create(
        {"service.name": os.environ.get("OTEL_SERVICE_NAME", "research-agent-worker")}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))  # endpoint from the env var
    trace.set_tracer_provider(provider)
    return provider


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--llm", choices=["mock", "claude"], default="mock",
                        help="'claude' calls the real Claude API, which costs money (default: mock)")
    parser.add_argument("--task-queue", default="research")
    parser.add_argument("--target", default=os.environ.get("CONDUCTOR_GRPC_TARGET", "localhost:9090"))
    parser.add_argument("--output-dir", type=pathlib.Path, default=pathlib.Path("demo-output"))
    parser.add_argument("--mock-delay", type=float, default=0.6, help="seconds per mock section")
    parser.add_argument("--fail-notify", action="store_true", help="make notify fail, to see the saga undo publish")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    tracer_provider = configure_tracing()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    llm = ClaudeLLM() if args.llm == "claude" else MockLLM(args.mock_delay, args.output_dir / "llm-calls.log")
    worker = Worker(args.task_queue, target=args.target, workflows=[ResearchAgent],
                    activities=make_activities(llm, args.output_dir, fail_notify=args.fail_notify))

    # SIGTERM (docker stop, kubectl delete pod) shuts down as gracefully as Ctrl+C: stop polling, let
    # in-flight activities finish and report.
    def graceful(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, graceful)
    try:
        worker.run()
    finally:
        if tracer_provider is not None:
            tracer_provider.shutdown()  # flush the last spans


if __name__ == "__main__":
    main()
