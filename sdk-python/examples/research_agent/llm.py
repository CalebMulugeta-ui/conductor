"""LLM backends for the draft_report activity.

MockLLM is the default: deterministic, free, and slow on purpose (it "writes" one section at a time) so you
can kill the worker mid-draft and watch the retry resume from the last checkpoint.

ClaudeLLM calls the real Claude API. It costs money, so it runs only with ``--llm claude`` and needs
credentials (ANTHROPIC_API_KEY, or an ``ant auth login`` profile).
"""
from __future__ import annotations

import contextvars
import pathlib
import threading
import time
from typing import Protocol

from conductor import NonRetryableError, activity
from conductor.activity import LeaseLostError

SECTIONS = ["Background", "Key findings", "Open questions", "Risks", "Recommendation"]


class LLM(Protocol):
    def draft(self, topic: str) -> dict: ...


class MockLLM:
    """Writes one section per ``delay`` seconds and checkpoints after each, so a retry continues where the
    previous attempt died. Every section written is logged to ``calls_log``, which is how the demo (and its
    tests) can show that a resumed workflow never re-runs finished work."""

    def __init__(self, delay: float = 0.6, calls_log: pathlib.Path | None = None) -> None:
        self.delay = delay
        self.calls_log = calls_log

    def draft(self, topic: str) -> dict:
        info = activity.info()
        done: list[str] = list((info.heartbeat_details or {}).get("sections", []))
        for title in SECTIONS[len(done):]:
            time.sleep(self.delay)  # "thinking"
            done.append(f"## {title}\n\nA deterministic placeholder paragraph about {topic}: {title.lower()}.\n")
            self._log(f"attempt={info.attempt} section={len(done)}")
            activity.heartbeat({"sections": done})  # checkpoint: a retry starts from here
        return {"topic": topic, "model": "mock", "markdown": f"# {topic}\n\n" + "\n".join(done)}

    def _log(self, line: str) -> None:
        if self.calls_log is not None:
            with self.calls_log.open("a", encoding="utf-8") as log:
                log.write(line + "\n")


class ClaudeLLM:
    """One streaming request to Claude. A half-finished response can't be resumed, so this checkpoints
    nothing: a retry starts the request over. A background thread heartbeats while the request is open,
    so the engine still notices within seconds if this worker dies."""

    MODEL = "claude-opus-5-5"

    def __init__(self) -> None:
        import anthropic  # optional dependency: pip install -e ".[claude]"

        self._anthropic = anthropic
        self._client = anthropic.Anthropic()  # credentials from the environment; the SDK retries 429/5xx twice

    def draft(self, topic: str) -> dict:
        anthropic = self._anthropic
        lease_lost = threading.Event()
        stop = threading.Event()
        keepalive = threading.Thread(target=contextvars.copy_context().run,
                                     args=(_heartbeat_until, stop, lease_lost), daemon=True)
        keepalive.start()
        try:
            with self._client.beta.messages.stream(
                model=self.MODEL,
                max_tokens=16000,
                output_config={"effort": "medium"},
                # On a safety decline, re-run on Anthropic's recommended fallback model instead of failing.
                betas=["server-side-fallback-2026-07-01"],
                fallbacks="default",
                system="You are a careful research assistant. Write concise, well-structured Markdown reports.",
                messages=[{"role": "user", "content":
                           f"Write a short research brief on: {topic}\n\n"
                           f"Use these sections as '##' headings: {', '.join(SECTIONS)}."}],
            ) as stream:
                for _ in stream:
                    if lease_lost.is_set():
                        raise LeaseLostError("another worker owns this task now")
                message = stream.get_final_message()
        except (anthropic.BadRequestError, anthropic.AuthenticationError,
                anthropic.PermissionDeniedError, anthropic.NotFoundError) as e:
            # Retrying won't fix a bad request or bad credentials: fail the activity for good.
            raise NonRetryableError(type(e).__name__, str(e)) from e
        finally:
            stop.set()
        # Anything else (rate limits and 5xx after the SDK's own retries, network errors) propagates as a
        # retryable failure, and the engine's retry policy takes over.

        if message.stop_reason == "refusal":
            category = message.stop_details.category if message.stop_details else None
            raise NonRetryableError("LLMRefused", f"Claude declined the request (category: {category})")
        text = "".join(block.text for block in message.content if block.type == "text")
        return {"topic": topic, "model": message.model, "markdown": text}


def _heartbeat_until(stop: threading.Event, lease_lost: threading.Event) -> None:
    while not stop.wait(0.5):
        try:
            activity.heartbeat()
        except LeaseLostError:
            lease_lost.set()
            return
