import json
import logging
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

REQUIRED_SCHEMA = {
    "event_id": str,
    "event_timestamp": str,
    "building_id": str,
    "zone_id": str,
    "zone_name": str,
    "sensor_id": str,
    "humidity_pct": (int, float),
    "co2_ppm": (int, float),
    "power_kw": (int, float),
    "occupancy_count": int,
}

DLQ_PATH = Path("data/bronze/dlq_rejected.jsonl")


def validate_telemetry_event(event: dict[str, Any]) -> tuple[bool, list[str]]:
    errors = []
    if not isinstance(event, dict):
        return False, ["Payload is not a JSON object"]

    for field, expected_type in REQUIRED_SCHEMA.items():
        if field not in event:
            errors.append(f"Missing required field: {field}")
        elif event[field] is None:
            errors.append(f"Null value in non-nullable field: {field}")
        elif not isinstance(event[field], expected_type):
            errors.append(f"Invalid type for {field}: expected {expected_type}, got {type(event[field]).__name__}")

    if "event_timestamp" in event and isinstance(event["event_timestamp"], str):
        try:
            datetime.fromisoformat(event["event_timestamp"])
        except ValueError:
            errors.append(f"Invalid ISO-8601 timestamp: {event['event_timestamp']}")

    temp = event.get("temperature_c")
    if temp is not None and not isinstance(temp, (int, float)):
        errors.append("Invalid type for temperature_c")

    return len(errors) == 0, errors


def route_to_dlq(event: Any, reasons: list[str], correlation_id: str = "N/A") -> None:
    DLQ_PATH.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "correlation_id": correlation_id,
        "rejected_at": datetime.utcnow().isoformat() + "Z",
        "reasons": reasons,
        "payload": event,
    }
    with open(DLQ_PATH, "a", encoding="utf-8") as f:
        f.write(json.dumps(record) + "\n")


def retry_with_backoff(
    fn: Callable[[], Any],
    max_retries: int = 3,
    base_delay: float = 0.25,
    logger: logging.Logger | None = None,
) -> Any:
    last_exc = None
    for attempt in range(1, max_retries + 1):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            if logger:
                logger.warning("Attempt %d/%d failed: %s", attempt, max_retries, exc)
            if attempt < max_retries:
                time.sleep(base_delay * (2 ** (attempt - 1)))
    raise last_exc