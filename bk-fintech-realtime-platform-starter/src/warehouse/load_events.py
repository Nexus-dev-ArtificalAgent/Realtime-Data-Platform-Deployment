import argparse
from datetime import datetime, timezone
import logging
import os
import re
from typing import Any, Dict, List, Tuple
import boto3
from botocore.client import Config
import clickhouse_connect

from src.common.serialization import deserialize_event
from src.common.validation import (
    ValidationError,
    validate_order_created,
    validate_product_viewed,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("warehouse_loader")

_S3_KEY_PATTERN = re.compile(
    r"topic=(?P<topic>[^/]+)/(?:dt=[^/]+/)?partition=(?P<partition>\d+)/offset=(?P<offset>\d+)\.json$"
)


def _parse_utc_datetime(raw_time: str) -> datetime:
    normalized = raw_time.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _extract_kafka_metadata(s3_key: str, obj_metadata: Dict[str, str]) -> Tuple[str, int, int]:
    match = _S3_KEY_PATTERN.search(s3_key)
    if match:
        return (
            match.group("topic"),
            int(match.group("partition")),
            int(match.group("offset")),
        )

    topic = obj_metadata.get("kafka_topic") or obj_metadata.get("topic") or "unknown"
    partition = int(obj_metadata.get("kafka_partition") or obj_metadata.get("partition") or 0)
    offset = int(obj_metadata.get("kafka_offset") or obj_metadata.get("offset") or 0)
    return topic, partition, offset


class WarehouseLoader:
    """Reads raw JSON objects from S3 Data Lake, validates schemas,

    and loads into ClickHouse analytical tables.
    """

    def __init__(
        self,
        s3_endpoint: str,
        bucket_name: str,
        clickhouse_host: str,
        clickhouse_port: int,
        clickhouse_db: str,
        clickhouse_user: str = "default",
        clickhouse_password: str = "",
        aws_access_key: str = "anykey",
        aws_secret_key: str = "anysecret",
    ):
        self.bucket_name = bucket_name
        self.s3_client = boto3.client(
            "s3",
            endpoint_url=s3_endpoint,
            aws_access_key_id=aws_access_key,
            aws_secret_access_key=aws_secret_key,
            config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
            region_name="us-east-1",
        )
        self.ch_client = clickhouse_connect.get_client(
            host=clickhouse_host,
            port=clickhouse_port,
            database=clickhouse_db,
            username=clickhouse_user,
            password=clickhouse_password,
        )

    def load_from_prefix(self, prefix: str = "raw/") -> Dict[str, int]:
        stats = {
            "scanned": 0,
            "orders_loaded": 0,
            "product_views_loaded": 0,
            "skipped": 0,
        }
        order_rows: List[List[Any]] = []
        view_rows: List[List[Any]] = []

        paginator = self.s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket_name, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if not key.endswith(".json"):
                    continue

                stats["scanned"] += 1

                # Lỗi đọc S3 (ClientError / BotoCoreError) sẽ văng thẳng ra ngoài để job fail
                response = self.s3_client.get_object(Bucket=self.bucket_name, Key=key)
                raw_bytes = response["Body"].read()
                obj_metadata = response.get("Metadata", {})

                try:
                    event = deserialize_event(raw_bytes)
                    event_type = event.get("event_type")
                    kafka_topic, kafka_partition, kafka_offset = _extract_kafka_metadata(
                        key, obj_metadata
                    )

                    if event_type == "OrderCreated":
                        validate_order_created(event)
                        order_rows.append(
                            [
                                event["event_id"],
                                _parse_utc_datetime(event["event_time"]),
                                event["order_id"],
                                event["customer_id"],
                                int(event["total_amount"]),
                                event["currency"],
                                kafka_topic,
                                kafka_partition,
                                kafka_offset,
                            ]
                        )
                    elif event_type == "ProductViewed":
                        validate_product_viewed(event)
                        view_rows.append(
                            [
                                event["event_id"],
                                _parse_utc_datetime(event["event_time"]),
                                event["customer_id"],
                                event["product_id"],
                                event["session_id"],
                                event["device_type"],
                                kafka_topic,
                                kafka_partition,
                                kafka_offset,
                            ]
                        )
                    else:
                        raise ValidationError(f"Unsupported or missing event_type: {event_type}")

                except (ValueError, TypeError, ValidationError, KeyError) as exc:
                    stats["skipped"] += 1
                    logger.warning("Skipping invalid event at %s: %s", key, exc)

        if order_rows:
            self.ch_client.insert(
                table="analytics.orders",
                data=order_rows,
                column_names=[
                    "event_id",
                    "event_time",
                    "order_id",
                    "customer_id",
                    "total_amount",
                    "currency",
                    "kafka_topic",
                    "kafka_partition",
                    "kafka_offset",
                ],
            )
            stats["orders_loaded"] = len(order_rows)

        if view_rows:
            self.ch_client.insert(
                table="analytics.product_views",
                data=view_rows,
                column_names=[
                    "event_id",
                    "event_time",
                    "customer_id",
                    "product_id",
                    "session_id",
                    "device_type",
                    "kafka_topic",
                    "kafka_partition",
                    "kafka_offset",
                ],
            )
            stats["product_views_loaded"] = len(view_rows)

        logger.info(
            "Warehouse load completed: scanned=%d, orders=%d, product_views=%d, skipped=%d",
            stats["scanned"],
            stats["orders_loaded"],
            stats["product_views_loaded"],
            stats["skipped"],
        )
        return stats


def main():
    default_s3 = os.getenv("S3_ENDPOINT_URL", "http://object-storage:8333")
    default_bucket = os.getenv("S3_BUCKET_NAME", "ecommerce-raw")
    default_ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    default_ch_port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    default_ch_db = os.getenv("CLICKHOUSE_DB", "analytics")
    default_ch_user = os.getenv("CLICKHOUSE_USER", "default")
    default_ch_password = os.getenv("CLICKHOUSE_PASSWORD", "")
    default_access = os.getenv("AWS_ACCESS_KEY_ID", "anykey")
    default_secret = os.getenv("AWS_SECRET_ACCESS_KEY", "anysecret")

    parser = argparse.ArgumentParser(description="Load S3 raw events to ClickHouse.")
    parser.add_argument("--prefix", type=str, default="raw/")
    args = parser.parse_args()

    loader = WarehouseLoader(
        s3_endpoint=default_s3,
        bucket_name=default_bucket,
        clickhouse_host=default_ch_host,
        clickhouse_port=default_ch_port,
        clickhouse_db=default_ch_db,
        clickhouse_user=default_ch_user,
        clickhouse_password=default_ch_password,
        aws_access_key=default_access,
        aws_secret_key=default_secret,
    )
    loader.load_from_prefix(prefix=args.prefix)


if __name__ == "__main__":
    main()