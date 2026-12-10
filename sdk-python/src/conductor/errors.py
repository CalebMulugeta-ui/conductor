"""Exceptions shared by workflow and activity code."""


class ActivityError(Exception):
    """Raised inside workflow code when an activity finally failed or timed out (retries exhausted)."""

    def __init__(self, type: str, message: str):
        super().__init__(f"{type}: {message}")
        self.type = type
        self.message = message


class NonRetryableError(Exception):
    """Raise from an activity to fail it permanently, skipping the retry policy (e.g. invalid input).

    ``type`` is what the workflow sees as ``ActivityError.type``. Raised from workflow code, it fails the
    workflow with that type instead of the class name, which is the portable choice across SDKs.
    """

    def __init__(self, type: str, message: str = ""):
        super().__init__(message)
        self.type = type


class CompensationError(Exception):
    """Raised by ``Saga.compensate()`` when one or more compensations failed for good."""

    def __init__(self, failures: list[tuple[str, ActivityError]]):
        super().__init__("compensation failed: " + ", ".join(f"{name} ({err})" for name, err in failures))
        self.failures = failures


class NonDeterminismError(BaseException):
    """Replay produced different commands than history recorded: the workflow code changed under a running
    workflow (SPEC §6.5). A BaseException, so workflow code's own ``except Exception`` can't swallow it.
    The worker reports it as a workflow task failure; the workflow stays blocked until fixed code is deployed.
    """


class WorkflowUsageError(BaseException):
    """Workflow code did something replay can't make deterministic, such as awaiting asyncio or network I/O."""
