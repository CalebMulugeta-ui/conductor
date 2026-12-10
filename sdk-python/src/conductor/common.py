"""Options shared by workflows and workers."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta

from conductor.v1 import worker_service_pb2 as pb


@dataclass(frozen=True)
class RetryPolicy:
    """How a failed activity is retried (exponential backoff with jitter, applied by the engine).

    ``maximum_attempts=0`` means unlimited (bounded only by ``schedule_to_close_timeout``).
    """
    initial_interval: timedelta = timedelta(seconds=1)
    backoff_coefficient: float = 2.0
    maximum_interval: timedelta | None = None
    maximum_attempts: int = 3
    non_retryable_error_types: tuple[str, ...] = field(default_factory=tuple)

    def to_proto(self) -> pb.RetryPolicy:
        proto = pb.RetryPolicy(backoff_coefficient=self.backoff_coefficient, maximum_attempts=self.maximum_attempts,
                               non_retryable_error_types=list(self.non_retryable_error_types))
        proto.initial_interval.FromTimedelta(self.initial_interval)
        if self.maximum_interval is not None:
            proto.maximum_interval.FromTimedelta(self.maximum_interval)
        return proto


def to_timedelta(value: timedelta | float | int) -> timedelta:
    """Durations may be given as timedelta or as seconds."""
    return value if isinstance(value, timedelta) else timedelta(seconds=value)
