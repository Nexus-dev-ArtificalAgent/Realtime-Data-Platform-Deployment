import json
from typing import Any, Dict


def serialize_event(event_data: Dict[str, Any]) -> bytes:
    """Serialize dictionary event to UTF-8 encoded JSON bytes.

    Ensures Vietnamese / Unicode characters are preserved correctly without ascii escaping.
    """
    return json.dumps(event_data, ensure_ascii=False).encode("utf-8")


def deserialize_event(raw_bytes: bytes) -> Dict[str, Any]:
    """Deserialize raw bytes into a Python dictionary.

    Raises:
        ValueError: If input is not valid UTF-8 or not valid JSON object.
    """
    if not isinstance(raw_bytes, (bytes, bytearray)):
        raise TypeError(f"Expected bytes, got {type(raw_bytes).__name__}")

    try:
        decoded_text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"Invalid UTF-8 payload: {exc}") from exc

    try:
        parsed = json.loads(decoded_text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON format: {exc}") from exc

    if not isinstance(parsed, dict):
        raise ValueError(f"Invalid JSON format: expected JSON object, got {type(parsed).__name__}")

    return parsed