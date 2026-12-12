from datetime import datetime, timezone
from typing import Optional


def build_s3_key(
    topic: str,
    partition: int,
    offset: int,
    event_time: Optional[str] = None,
) -> str:
    """Builds deterministic S3 object key according to data contract:

    raw/topic=<topic>/dt=<UTC-event-date>/partition=<partition>/offset=<zero-padded-offset>.json
    If event_time is missing or invalid, stores under raw/invalid/ prefix.
    """
    padded_offset = f"{offset:020d}"

    if not event_time or not isinstance(event_time, str):
        return f"raw/invalid/topic={topic}/partition={partition}/offset={padded_offset}.json"

    try:
        # Hỗ trợ định dạng ISO-8601 chuẩn (bao gồm hậu tố 'Z' hoặc '+00:00')
        normalized_time = event_time.strip().replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized_time)

        # Nếu chuỗi thời gian chưa có múi giờ (naive), mặc định gán là UTC; nếu có thì chuyển về UTC
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)

        utc_date = dt.strftime("%Y-%m-%d")
    except ValueError:
        return f"raw/invalid/topic={topic}/partition={partition}/offset={padded_offset}.json"

    return f"raw/topic={topic}/dt={utc_date}/partition={partition}/offset={padded_offset}.json"