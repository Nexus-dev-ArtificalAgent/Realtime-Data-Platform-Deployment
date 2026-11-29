from datetime import datetime
import json
from pathlib import Path
from typing import Any, Dict
import jsonschema


class ValidationError(Exception):
    """Custom exception raised when an event violates schema or business logic."""

    def __init__(self, message: str, error_type: str = "VALIDATION_ERROR"):
        super().__init__(message)
        self.error_type = error_type


_SCHEMA_CACHE: Dict[str, Dict[str, Any]] = {}


def load_schema(schema_name: str) -> Dict[str, Any]:
    """Loads and caches a JSON schema from the contracts directory."""
    if schema_name not in _SCHEMA_CACHE:
        current_dir = Path(__file__).resolve().parent
        repo_root = current_dir.parent.parent
        schema_path = repo_root / "contracts" / schema_name

        if not schema_path.exists():
            raise FileNotFoundError(f"Schema not found at {schema_path}")

        with open(schema_path, "r", encoding="utf-8") as f:
            _SCHEMA_CACHE[schema_name] = json.load(f)

    return _SCHEMA_CACHE[schema_name]


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_strict_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _validate_utc_timestamp(event: Dict[str, Any]) -> None:
    raw_time = event.get("event_time")
    if not isinstance(raw_time, str) or not raw_time.strip():
        raise ValidationError("Invalid event_time: must be a non-empty ISO-8601 string")

    normalized = raw_time.replace("Z", "+00:00") if raw_time.endswith("Z") else raw_time
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValidationError(f"Invalid event_time ISO-8601 format: {raw_time}") from exc

    if parsed.tzinfo is None or parsed.utcoffset().total_seconds() != 0:
        raise ValidationError(f"Invalid event_time: must be UTC timezone, got {raw_time}")


def validate_order_created(event: Dict[str, Any]) -> None:
    """Validates an OrderCreated event against both JSON Schema and business invariants.

    Business Invariants:
    1. Boolean values must not be accepted for integer fields.
    2. total_amount must exactly equal sum(item['quantity'] * item['unit_price']).
    3. event_time must be a valid ISO-8601 UTC timestamp.
    """
    if not isinstance(event, dict):
        raise ValidationError("Event must be a dictionary")

    if "event_version" in event and not _is_strict_int(event["event_version"]):
        raise ValidationError("Boolean or non-int value not allowed for event_version")

    if "total_amount" in event and not _is_strict_number(event["total_amount"]):
        raise ValidationError("Boolean or non-numeric value not allowed for total_amount")

    items = event.get("items")
    if isinstance(items, list):
        for idx, item in enumerate(items):
            if isinstance(item, dict):
                if "quantity" in item and not _is_strict_int(item["quantity"]):
                    raise ValidationError(
                        f"Boolean or non-int value not allowed for items[{idx}].quantity"
                    )
                if "unit_price" in item and not _is_strict_number(item["unit_price"]):
                    raise ValidationError(
                        f"Boolean or non-numeric value not allowed for items[{idx}].unit_price"
                    )

    schema = load_schema("order_created.schema.json")
    try:
        jsonschema.validate(instance=event, schema=schema)
    except jsonschema.ValidationError as exc:
        raise ValidationError(f"Schema validation failed: {exc.message}") from exc

    _validate_utc_timestamp(event)

    expected_total = sum(
        item["quantity"] * item["unit_price"] for item in event["items"]
    )
    if event["total_amount"] != expected_total:
        raise ValidationError(
            f"Business invariant failed: total_amount ({event['total_amount']}) "
            f"!= calculated total ({expected_total})",
            error_type="INVARIANT_VIOLATION",
        )


def validate_product_viewed(event: Dict[str, Any]) -> None:
    """Validates a ProductViewed event against JSON Schema and UTC timestamp rule."""
    if not isinstance(event, dict):
        raise ValidationError("Event must be a dictionary")

    if "event_version" in event and not _is_strict_int(event["event_version"]):
        raise ValidationError("Boolean or non-int value not allowed for event_version")

    schema = load_schema("product_viewed.schema.json")
    try:
        jsonschema.validate(instance=event, schema=schema)
    except jsonschema.ValidationError as exc:
        raise ValidationError(f"Schema validation failed: {exc.message}") from exc

    _validate_utc_timestamp(event)