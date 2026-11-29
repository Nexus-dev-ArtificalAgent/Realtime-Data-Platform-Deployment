import argparse
import base64
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import sys
import time
from typing import Any, Dict, Optional

from confluent_kafka import Consumer, KafkaError, KafkaException

from src.common.serialization import deserialize_event
from src.common.validation import ValidationError, validate_order_created

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("order_consumer")


class OrderConsumer:
    """Kafka Consumer implementing strict manual commit and quarantine envelope routing."""

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topic: str = "order-events",
        output_dir: str = "data",
        crash_after_write_event_id: Optional[str] = None,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.topic = topic
        self.output_dir = Path(output_dir)
        self.crash_after_write_event_id = crash_after_write_event_id

        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.processed_path = self.output_dir / "processed.jsonl"
        self.quarantine_path = self.output_dir / "quarantine.jsonl"

        self.conf = {
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": self.group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
        self.consumer = Consumer(self.conf)
        self.running = True

    def _append_to_file(self, file_path: Path, data: Dict[str, Any]) -> None:
        """Appends a single JSON envelope to JSONL and calls fsync for disk durability."""
        line = json.dumps(data, ensure_ascii=False) + "\n"
        with open(file_path, "a", encoding="utf-8") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())

    def _build_quarantine_envelope(self, msg: Any, raw_value: bytes, error_type: str, reason: str) -> Dict[str, Any]:
        raw_key = msg.key()
        return {
            "quarantined_at": datetime.now(timezone.utc).isoformat(),
            "topic": msg.topic(),
            "partition": msg.partition(),
            "offset": msg.offset(),
            "key_base64": base64.b64encode(raw_key).decode("ascii") if isinstance(raw_key, (bytes, bytearray)) else None,
            "payload_base64": base64.b64encode(raw_value).decode("ascii"),
            "error_type": error_type,
            "reason": reason,
        }

    def process_message(self, msg: Any) -> bool:
        """Processes a single Kafka message.

        Returns True if offset should be committed, False if infrastructure error.
        """
        raw_value = msg.value()
        if not isinstance(raw_value, (bytes, bytearray)):
            raw_bytes = b"" if raw_value is None else str(raw_value).encode("utf-8", errors="replace")
            envelope = self._build_quarantine_envelope(
                msg=msg,
                raw_value=raw_bytes,
                error_type="INVALID_PAYLOAD_TYPE",
                reason=f"Expected bytes payload, got {type(raw_value).__name__}",
            )
            try:
                self._append_to_file(self.quarantine_path, envelope)
            except OSError as exc:
                logger.error("Failed writing quarantine record to disk: %s", exc)
                return False
            return True

        raw_bytes = bytes(raw_value)

        try:
            event = deserialize_event(raw_bytes)
            validate_order_created(event)
        except ValueError as exc:
            envelope = self._build_quarantine_envelope(
                msg=msg,
                raw_value=raw_bytes,
                error_type="DESERIALIZATION_ERROR",
                reason=str(exc),
            )
            try:
                self._append_to_file(self.quarantine_path, envelope)
            except OSError as io_exc:
                logger.error("Failed writing quarantine record to disk: %s", io_exc)
                return False
            logger.warning(
                "Quarantined message at %s [%d] @ offset %d: %s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
                exc,
            )
            return True
        except ValidationError as exc:
            envelope = self._build_quarantine_envelope(
                msg=msg,
                raw_value=raw_bytes,
                error_type=exc.error_type,
                reason=str(exc),
            )
            try:
                self._append_to_file(self.quarantine_path, envelope)
            except OSError as io_exc:
                logger.error("Failed writing quarantine record to disk: %s", io_exc)
                return False
            logger.warning(
                "Quarantined invalid order at %s [%d] @ offset %d (%s): %s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
                exc.error_type,
                exc,
            )
            return True

        processed_record = {
            "processed_at": datetime.now(timezone.utc).isoformat(),
            "topic": msg.topic(),
            "partition": msg.partition(),
            "offset": msg.offset(),
            "event": event,
        }

        try:
            self._append_to_file(self.processed_path, processed_record)
            logger.info(
                "[PERSISTED] event_id=%s order_id=%s partition=%d offset=%d",
                event.get("event_id"),
                event.get("order_id"),
                msg.partition(),
                msg.offset(),
            )
        except OSError as exc:
            logger.error("Failed persisting event to disk: %s", exc)
            return False

        if self.crash_after_write_event_id and event.get("event_id") == self.crash_after_write_event_id:
            logger.critical(
                "Simulated crash triggered after write for event_id=%s (before offset commit)",
                self.crash_after_write_event_id,
            )
            sys.exit(42)

        try:
            self.consumer.commit(message=msg, asynchronous=False)
            logger.info(
                "[OFFSET_COMMITTED] event_id=%s partition=%d offset=%d",
                event.get("event_id"),
                msg.partition(),
                msg.offset(),
            )
            return True
        except KafkaException as exc:
            logger.error("Failed committing offset for event_id=%s: %s", event.get("event_id"), exc)
            return False

    def start(self, max_records: Optional[int] = None, idle_timeout: float = 15.0) -> None:
        self.consumer.subscribe([self.topic])
        logger.info("Consumer group '%s' subscribed to topic '%s'. Listening...", self.group_id, self.topic)

        processed_count = 0
        last_message_time = time.monotonic()

        try:
            while self.running:
                if max_records is not None and processed_count >= max_records:
                    logger.info("Reached max_records=%d. Stopping consumer.", max_records)
                    break

                msg = self.consumer.poll(timeout=1.0)
                if msg is None:
                    if idle_timeout is not None and (time.monotonic() - last_message_time) >= idle_timeout:
                        logger.info("Idle timeout (%.1fs) reached. Stopping consumer.", idle_timeout)
                        break
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error("Kafka consumer error: %s", msg.error())
                    self.running = False
                    break

                last_message_time = time.monotonic()
                should_commit = self.process_message(msg)
                if not should_commit:
                    logger.error("Infrastructure error detected. Halting consumer before committing next offset.")
                    self.running = False
                    break

                processed_count += 1
        finally:
            try:
                self.consumer.close()
                logger.info("Consumer closed cleanly.")
            except Exception as exc:
                logger.warning("Error closing consumer: %s", exc)


def main():
    parser = argparse.ArgumentParser(description="Consume OrderCreated events and append to JSONL.")
    parser.add_argument("--group", type=str, required=True)
    parser.add_argument("--output-dir", type=str, default="data")
    parser.add_argument("--topic", type=str, default="order-events")
    parser.add_argument("--bootstrap-servers", type=str, default="localhost:9092")
    parser.add_argument("--crash-after-write-event-id", type=str, default=None)
    parser.add_argument("--max-records", type=int, default=None)

    args = parser.parse_args()
    consumer = OrderConsumer(
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group,
        topic=args.topic,
        output_dir=args.output_dir,
        crash_after_write_event_id=args.crash_after_write_event_id,
    )
    consumer.start(max_records=args.max_records)


if __name__ == "__main__":
    main()