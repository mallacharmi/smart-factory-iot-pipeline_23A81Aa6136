#!/usr/bin/env python3
"""
Smart Factory Sensor Simulator
Simulates 50 IoT sensors publishing Avro-serialized data to MQTT broker.
10% of messages are intentionally malformed to test the DLQ.
"""

import os
import time
import random
import json
import struct
import logging
import io
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
import requests
import avro.schema
import avro.io

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

# Configuration from environment variables
MQTT_HOST = os.environ.get("MQTT_HOST", "localhost")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
PUBLISH_INTERVAL = float(os.environ.get("PUBLISH_INTERVAL", "1.0"))
NUM_SENSORS = int(os.environ.get("NUM_SENSORS", "50"))
MALFORMED_PROBABILITY = float(os.environ.get("MALFORMED_PROBABILITY", "0.10"))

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

SCHEMA_V2 = {
    "type": "record",
    "name": "SensorReading",
    "namespace": "com.factory.sensors",
    "fields": [
        {"name": "sensor_id", "type": "long"},
        {"name": "temperature", "type": "double"},
        {"name": "humidity", "type": "double", "default": 0.0},
        {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
    ]
}

SCHEMA_V3 = {
    "type": "record",
    "name": "SensorReading",
    "namespace": "com.factory.sensors",
    "fields": [
        {"name": "sensor_id", "type": "long"},
        {"name": "temp_celsius", "type": "double"},
        {"name": "humidity", "type": "double", "default": 0.0},
        {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
    ]
}

SCHEMAS = [SCHEMA_V1, SCHEMA_V2, SCHEMA_V3]
SCHEMA_VERSIONS = {1: SCHEMA_V1, 2: SCHEMA_V2, 3: SCHEMA_V3}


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
    raise RuntimeError("Schema Registry did not become available in time.")


def get_schema_id(subject: str, schema_version: int) -> int:
    """Fetch the schema ID from the Schema Registry for a given subject and version."""
    url = f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions/{schema_version}"
    resp = requests.get(url, timeout=10)
    if resp.status_code != 200:
        raise RuntimeError(f"Could not get schema id for version {schema_version}: {resp.text}")
    return resp.json()["id"]


def serialize_avro_with_schema_id(schema_dict: dict, record: dict, schema_id: int) -> bytes:
    """
    Serialize a record using Avro schema and prepend the Confluent wire format header.
    Wire format: [0x00][4-byte schema_id][avro_bytes]
    """
    schema = avro.schema.parse(json.dumps(schema_dict))
    buf = io.BytesIO()
    encoder = avro.io.BinaryEncoder(buf)
    writer = avro.io.DatumWriter(schema)
    writer.write(record, encoder)
    avro_bytes = buf.getvalue()

    # Confluent wire format: magic byte + 4-byte schema ID + avro payload
    header = struct.pack(">bI", 0, schema_id)
    return header + avro_bytes


def generate_sensor_reading(sensor_id: int, schema_version: int) -> dict:
    """Generate a sensor reading record for the given schema version."""
    ts = int(datetime.now(timezone.utc).timestamp() * 1000)
    temp = round(random.uniform(15.0, 75.0), 2)
    humidity = round(random.uniform(20.0, 90.0), 2)

    if schema_version == 1:
        return {"sensor_id": sensor_id, "temperature": temp, "timestamp": ts}
    elif schema_version == 2:
        return {"sensor_id": sensor_id, "temperature": temp, "humidity": humidity, "timestamp": ts}
    elif schema_version == 3:
        return {"sensor_id": sensor_id, "temp_celsius": temp, "humidity": humidity, "timestamp": ts}
    else:
        raise ValueError(f"Unknown schema version: {schema_version}")


def generate_malformed_payload(sensor_id: int) -> bytes:
    """Generate a malformed payload that will fail Avro deserialization."""
    malformed_types = [
        # Plain JSON (not Avro-encoded)
        lambda: json.dumps({"sensor_id": sensor_id, "temperature": 42.0, "timestamp": int(time.time() * 1000)}).encode(),
        # Random bytes
        lambda: os.urandom(random.randint(10, 50)),
        # Plain text
        lambda: f"SENSOR_{sensor_id}_ERROR_{random.randint(1000, 9999)}".encode(),
        # JSON with missing required fields
        lambda: json.dumps({"sensor_id": sensor_id}).encode(),
        # Truncated data
        lambda: b"\x00\x00\x00\x00\x01" + os.urandom(5),
    ]
    return random.choice(malformed_types)()


class SensorSimulator:
    def __init__(self):
        self.client = mqtt.Client(client_id=f"sensor-simulator-{random.randint(1000, 9999)}")
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.schema_ids = {}
        self.connected = False

    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            logger.info("Connected to MQTT broker")
            self.connected = True
        else:
            logger.error(f"Failed to connect to MQTT broker, rc={rc}")

    def _on_disconnect(self, client, userdata, rc):
        logger.warning(f"Disconnected from MQTT broker, rc={rc}")
        self.connected = False

    def connect(self):
        """Connect to MQTT broker with retry logic."""
        for attempt in range(30):
            try:
                self.client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
                self.client.loop_start()
                time.sleep(2)
                if self.connected:
                    logger.info(f"Successfully connected to MQTT at {MQTT_HOST}:{MQTT_PORT}")
                    return
            except Exception as e:
                logger.warning(f"MQTT connection attempt {attempt+1}/30 failed: {e}")
                time.sleep(5)
        raise RuntimeError("Could not connect to MQTT broker")

    def load_schema_ids(self):
        """Load schema IDs from Schema Registry."""
        subject = "raw-sensors-value"
        for version in [1, 2, 3]:
            schema_id = get_schema_id(subject, version)
            self.schema_ids[version] = schema_id
            logger.info(f"Loaded schema v{version} ID: {schema_id}")

    def publish_reading(self, sensor_id: int):
        """Publish a sensor reading to MQTT."""
        line = ((sensor_id - 1) // 10) + 1
        mqtt_topic = f"factory/line/{line}/sensor/{sensor_id}"

        is_malformed = random.random() < MALFORMED_PROBABILITY

        if is_malformed:
            payload = generate_malformed_payload(sensor_id)
            logger.debug(f"Publishing MALFORMED payload for sensor {sensor_id} to {mqtt_topic}")
        else:
            schema_version = random.choice([1, 2, 3])
            record = generate_sensor_reading(sensor_id, schema_version)
            schema_dict = SCHEMA_VERSIONS[schema_version]
            schema_id = self.schema_ids[schema_version]
            payload = serialize_avro_with_schema_id(schema_dict, record, schema_id)
            logger.debug(f"Publishing v{schema_version} reading for sensor {sensor_id}: {record}")

        result = self.client.publish(mqtt_topic, payload, qos=1)
        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            logger.warning(f"Failed to publish to {mqtt_topic}, rc={result.rc}")

    def run(self):
        """Main simulation loop."""
        logger.info(f"Starting sensor simulation: {NUM_SENSORS} sensors, interval={PUBLISH_INTERVAL}s")
        logger.info(f"Malformed probability: {MALFORMED_PROBABILITY*100:.0f}%")

        while True:
            sensor_id = random.randint(1, NUM_SENSORS)
            try:
                self.publish_reading(sensor_id)
            except Exception as e:
                logger.error(f"Error publishing reading for sensor {sensor_id}: {e}")
            time.sleep(PUBLISH_INTERVAL)


def main():
    logger.info("=== Smart Factory Sensor Simulator Starting ===")

    # Wait for Schema Registry
    wait_for_schema_registry()

    simulator = SensorSimulator()

    # Connect to MQTT
    simulator.connect()

    # Load schema IDs
    simulator.load_schema_ids()

    # Start simulation
    simulator.run()


if __name__ == "__main__":
    main()
