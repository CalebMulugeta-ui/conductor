"""JSON payload encoding ("json/plain"), the only encoding the engine accepts today (SPEC §5.2)."""
import json
from typing import Any

from conductor.v1 import common_pb2

ENCODING = "json/plain"


def to_payload(value: Any) -> common_pb2.Payload:
    return common_pb2.Payload(data=json.dumps(value, separators=(",", ":")).encode(), encoding=ENCODING)


def from_payload(payload: common_pb2.Payload) -> Any:
    return json.loads(payload.data) if payload.data else None


def to_json_text(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"))
