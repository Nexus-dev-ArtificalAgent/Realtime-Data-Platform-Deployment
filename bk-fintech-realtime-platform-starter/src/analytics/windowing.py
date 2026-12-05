from datetime import datetime, timezone
from typing import Union


def window_start_utc(event_time: Union[str, datetime]) -> str:
    """Converts a timezone-aware ISO-8601 timestamp to UTC and floors it to a 1-minute window.

    Output format: YYYY-MM-DDTHH:MM:00Z

    Raises:
        ValueError: If event_time is naive (lacks timezone) or malformed.
    """
    if isinstance(event_time, datetime):
        dt = event_time
    elif isinstance(event_time, str):
        raw = event_time.strip()
        if not raw:
            raise ValueError("Timestamp string must not be empty")
        # Hỗ trợ hậu tố 'Z' trên Python 3.10+ (bao gồm cả Python 3.12 đang dùng)
        normalized = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
        try:
            dt = datetime.fromisoformat(normalized)
        except ValueError as exc:
            raise ValueError(f"Malformed ISO-8601 timestamp: {event_time!r}") from exc
    else:
        raise ValueError(f"Unsupported event_time type: {type(event_time).__name__}")

    # Bắt buộc kiểm tra múi giờ: từ chối datetime naive (thiếu tzinfo hoặc utcoffset là None)
    if dt.tzinfo is None or dt.tzinfo.utcoffset(dt) is None:
        raise ValueError(f"Timestamp must be timezone-aware, got naive timestamp: {event_time!r}")

    utc_dt = dt.astimezone(timezone.utc)
    floored_dt = utc_dt.replace(second=0, microsecond=0)
    return floored_dt.strftime("%Y-%m-%dT%H:%M:00Z")
