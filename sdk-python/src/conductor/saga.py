"""The saga pattern (SPEC §6.6) as plain workflow code, the same design as the Java testkit's Saga."""
from __future__ import annotations

from typing import Any, Callable

from conductor import workflow
from conductor.errors import ActivityError, CompensationError


class Saga:
    """After each step succeeds, register the activity that undoes it; if a later step fails, ``compensate()``
    runs the registered undos newest-first.

    Compensations are ordinary activities, so each gets durable retries, and a crash halfway through
    compensating resumes at the next undo. The list needs no persistence: replay rebuilds it by re-running
    the same ``add_compensation`` calls.
    """

    def __init__(self) -> None:
        self._compensations: list[tuple[str | Callable, Any, dict]] = []

    def add_compensation(self, activity: str | Callable, arg: Any = None, **activity_options) -> None:
        self._compensations.append((activity, arg, activity_options))

    async def compensate(self) -> None:
        """Runs every compensation, newest first. One that fails for good doesn't stop the rest (an
        un-refunded charge is worse than a reported failure).

        Raises ``CompensationError`` listing the ones that failed.
        """
        failures: list[tuple[str, ActivityError]] = []
        while self._compensations:
            activity, arg, options = self._compensations.pop()
            try:
                await workflow.execute_activity(activity, arg, **options)
            except ActivityError as e:
                failures.append((workflow._activity_name(activity), e))
        if failures:
            raise CompensationError(failures)
