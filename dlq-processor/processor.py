#!/usr/bin/env python3
"""
Dead Letter Queue Processor
Consumes malformed messages from sensor-dlq, attempts recovery,
and republishes corrected messages to raw-sensors.
"""

import os
import time
import json
import struct
import logging
import io
import base64
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
import requests
import avro.schema
import avro.io

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("dlq-processor")

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
DLQ_TOPIC = os.environ.get("DLQ_TOPIC", "sensor-dlq")
RAW_SENSORS_TOPIC = os.environ.get("RAW_SENSORS_TOPIC", "raw-sensors")
CONSUMER_GROUP = os.environ.get("CONSUMER_GROUP", "dlq-processor-group")

SCHEMA_V1 = {
    "type": "record",
    "name": "SensorReading",
    "namespace": "com.factory.sensors",
    "fields": [
        {"name": "sensor_id", "type": "long"},
        {"name": "temperature", "type": "double"},
        {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
    ]
}


def wait_for_kafka(max_retries=30, delay=5):
    """Wait until Kafka is available."""
    from confluent_kafka.admin import AdminClient
    for attempt in range(max_retries):
        try:
            admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
            metadata = admin.list_topics(timeout=5)
            logger.info("Kafka is available.")
            return True
        except Exception as e:
            logger.warning(f"Kafka not ready (attempt {attempt+1}/{max_retries}): {e}")
            time.sleep(delay)
    raise RuntimeError("Kafka did not become available in time.")


def wait_for_schema_registry(max_retries=30, delay=5):
    """Wait until Schema Registry is available."""
    for attempt in range(max_retries):
        try:
            resp = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects", timeout=5)
            if resp.status_code == 200:
                logger.info("Schema Registry is available.")
                return True
        except Exception as e:
            logger.warning(f"Schema Registry not ready (attempt {attempt+1}/{max_retries}): {e}")
        time.sleep(delay)
    raise RuntimeError("Schema Registry did not become available.")


def get_schema_id(subject: str, version: int) -> int:
    """Get schema ID from registry."""
    url = f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions/{version}"
    resp = requests.get(url, timeout=10)
    resp.raise_for_status()
    return resp.json()["id"]


def serialize_avro_confluent(schema_dict: dict, record: dict, schema_id: int) -> bytes:
    """Serialize record with Confluent wire format."""
    schema = avro.schema.parse(json.dumps(schema_dict))
    buf = io.BytesIO()
    encoder = avro.io.BinaryEncoder(buf)
    writer = avro.io.DatumWriter(schema)
    writer.write(record, encoder)
    avro_bytes = buf.getvalue()
    header = struct.pack(">bI", 0, schema_id)
    return header + avro_bytes


def attempt_recovery(raw_payload: bytes, headers: dict) -> dict | None:
    """
    Try to recover a malformed message.
    Returns a corrected record dict or None if unrecoverable.
    """
    if raw_payload is None or len(raw_payload) == 0:
        logger.warning("Empty payload, cannot recover")
        return None

    # Strategy 1: Try to parse as JSON
    try:
        data = json.loads(raw_payload.decode("utf-8", errors="replace"))
        if isinstance(data, dict):
            sensor_id = data.get("sensor_id")
            if sensor_id is not None:
                # Build a v1 record
                ts = data.get("timestamp", int(datetime.now(timezone.utc).timestamp() * 1000))
                temp = data.get("temperature", data.get("temp_celsius", 25.0))
                record = {
                    "sensor_id": int(sensor_id),
                    "temperature": float(temp),
                    "timestamp": int(ts)
                }
                logger.info(f"Recovered JSON payload: sensor_id={sensor_id}")
                return record
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
        pass

    # Strategy 2: Try to extract sensor ID from plain text
    try:
        text = raw_payload.decode("utf-8", errors="replace")
        # Look for patterns like SENSOR_42_ERROR_1234
        import re
        match = re.search(r"SENSOR_(\d+)", text)
        if match:
            sensor_id = int(match.group(1))
            record = {
                "sensor_id": sensor_id,
                "temperature": 0.0,
                "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000)
            }
            logger.info(f"Recovered text payload: sensor_id={sensor_id} (default values)")
            return record
    except Exception:
        pass

    logger.warning(f"Could not recover payload (len={len(raw_payload)}), discarding")
    return None


class DLQProcessor:
    def __init__(self):
        self.consumer = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": CONSUMER_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
            "auto.commit.interval.ms": 5000,
        })
        self.producer = Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "acks": "all",
            "retries": 3,
        })
        self.schema_id_v1 = None
        self.processed_count = 0
        self.recovered_count = 0
        self.failed_count = 0

    def delivery_report(self, err, msg):
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}] @ {msg.offset()}")

    def load_schema_ids(self):
        self.schema_id_v1 = get_schema_id("raw-sensors-value", 1)
        logger.info(f"Loaded schema v1 ID: {self.schema_id_v1}")

    def process_message(self, msg):
        """Process a single DLQ message."""
        self.processed_count += 1
        raw_payload = msg.value()

        # Extract headers
        headers = {}
        if msg.headers():
            for k, v in msg.headers():
                try:
                    headers[k] = v.decode("utf-8") if v else ""
                except Exception:
                    headers[k] = repr(v)

        # Log error details from headers
        error_class = headers.get("kafka.connect.errors.exception.class.name", "Unknown")
        error_msg = headers.get("kafka.connect.errors.exception.message", "No message")
        original_topic = headers.get("kafka.connect.errors.topic", DLQ_TOPIC)
        original_partition = headers.get("kafka.connect.errors.partition", "?")
        original_offset = headers.get("kafka.connect.errors.offset", "?")

        logger.info(
            f"[DLQ] Processing message #{self.processed_count} | "
            f"Original: {original_topic}[{original_partition}]@{original_offset} | "
            f"Error: {error_class} - {error_msg[:100]}"
        )

        if raw_payload:
            logger.info(f"[DLQ] Raw payload ({len(raw_payload)} bytes): {raw_payload[:80]!r}...")

        # Attempt recovery
        recovered = attempt_recovery(raw_payload, headers)

        if recovered:
            try:
                serialized = serialize_avro_confluent(SCHEMA_V1, recovered, self.schema_id_v1)
                key = str(recovered["sensor_id"]).encode()
                self.producer.produce(
                    RAW_SENSORS_TOPIC,
                    key=key,
                    value=serialized,
                    callback=self.delivery_report
                )
                self.producer.poll(0)
                self.recovered_count += 1
                logger.info(
                    f"[DLQ] ✓ Recovered and republished sensor {recovered['sensor_id']} "
                    f"(total recovered: {self.recovered_count})"
                )
            except Exception as e:
                self.failed_count += 1
                logger.error(f"[DLQ] ✗ Failed to serialize recovered record: {e}")
        else:
            self.failed_count += 1
            logger.warning(
                f"[DLQ] ✗ Unrecoverable message discarded "
                f"(total failed: {self.failed_count})"
            )

        # Periodic stats
        if self.processed_count % 10 == 0:
            logger.info(
                f"[DLQ] Stats: processed={self.processed_count}, "
                f"recovered={self.recovered_count}, "
                f"failed={self.failed_count}"
            )

    def run(self):
        """Main consumer loop."""
        self.consumer.subscribe([DLQ_TOPIC])
        logger.info(f"Subscribed to DLQ topic: {DLQ_TOPIC}")
        logger.info(f"Will republish recovered messages to: {RAW_SENSORS_TOPIC}")

        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug(f"Reached end of partition {msg.partition()}")
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                    continue
                try:
                    self.process_message(msg)
                except Exception as e:
                    logger.error(f"Unexpected error processing DLQ message: {e}", exc_info=True)
        except KeyboardInterrupt:
            logger.info("DLQ Processor shutting down...")
        finally:
            self.producer.flush(timeout=10)
            self.consumer.close()
            logger.info(
                f"Final stats: processed={self.processed_count}, "
                f"recovered={self.recovered_count}, "
                f"failed={self.failed_count}"
            )


def main():
    logger.info("=== DLQ Processor Starting ===")
    wait_for_kafka()
    wait_for_schema_registry()

    processor = DLQProcessor()
    processor.load_schema_ids()
    processor.run()


if __name__ == "__main__":
    main()
