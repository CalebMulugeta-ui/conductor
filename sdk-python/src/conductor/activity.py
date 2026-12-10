"""The API activity code uses. Activities are ordinary functions that do the real work (LLM calls, I/O).
They may run more than once (at-least-once), so side effects should be keyed on ``info().idempotency_key``.
"""
from __future__ import annotations

import contextvars
from dataclasses import dataclass
from typing import Any, Callable

__all__ = ["defn", "heartbeat", "info", "ActivityInfo"]


@dataclass(frozen=True)
class ActivityInfo:
    workflow_id: str
    activity_type: str
    attempt: int
    idempotency_key: str
    heartbeat_details: Any


class _Context:
    """Set by the worker while an activity runs."""

    def __init__(self, info: ActivityInfo, send_heartbeat: Callable[[Any], None]) -> None:
        self.info = info
        self.send_heartbeat = send_heartbeat


_current: contextvars.ContextVar[_Context] = contextvars.ContextVar("conductor_activity_context")


def defn(fn: Callable | None = None, *, name: str | None = None):
    """Marks a function (sync or async) as an activity. ``name`` defaults to the function name."""

    def mark(target: Callable) -> Callable:
        target.__conductor_activity_name__ = name or target.__name__
        return target

    return mark(fn) if fn is not None else mark


def heartbeat(details: Any = None) -> None:
    """Tells the engine this activity is alive, extending its lease, and records ``details`` (JSON) as a
    progress checkpoint that a retry can resume from (``info().heartbeat_details``).

    Raises ``LeaseLostError`` if the engine already gave this task to another worker: stop working.
    """
    _context().send_heartbeat(details)


def info() -> ActivityInfo:
    return _context().info


def _context() -> _Context:
    context = _current.get(None)
    if context is None:
        raise RuntimeError("not inside an activity")
    return context


class LeaseLostError(Exception):
    """The activity's lease expired and the task was handed to someone else; this attempt's result would be
    rejected anyway (fencing), so the activity should stop."""
