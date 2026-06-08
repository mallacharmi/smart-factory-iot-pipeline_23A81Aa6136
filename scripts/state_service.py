#!/usr/bin/env python3
"""
State Management Service
Reads from raw-sensors → writes to sensor-current-state (log-compacted).
Key = sensor_id ensures log compaction keeps only the latest reading per sensor.
"""
import os, time, json, struct, logging, io, requests
import avro.schema, avro.io
from confluent_kafka import Consumer, Producer, KafkaError

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
logger = logging.getLogger("state-service")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCHEMA_REGISTRY = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
RAW_TOPIC       = os.environ.get("RAW_SENSORS_TOPIC", "raw-sensors")
STATE_TOPIC     = os.environ.get("STATE_TOPIC", "sensor-current-state")
GROUP_ID        = os.environ.get("CONSUMER_GROUP", "state-service-group")

schema_cache = {}

INLINE_SCHEMAS = {
    1: {"type":"record","name":"SensorReading","namespace":"com.factory.sensors","fields":[
        {"name":"sensor_id","type":"long"},{"name":"temperature","type":"double"},
        {"name":"timestamp","type":"long","logicalType":"timestamp-millis"}]},
    2: {"type":"record","name":"SensorReading","namespace":"com.factory.sensors","fields":[
        {"name":"sensor_id","type":"long"},{"name":"temperature","type":"double"},
        {"name":"humidity","type":"double","default":0.0},
        {"name":"timestamp","type":"long","logicalType":"timestamp-millis"}]},
    3: {"type":"record","name":"SensorReading","namespace":"com.factory.sensors","fields":[
        {"name":"sensor_id","type":"long"},{"name":"temp_celsius","type":"double"},
        {"name":"humidity","type":"double","default":0.0},
        {"name":"timestamp","type":"long","logicalType":"timestamp-millis"}]},
}


def wait_for_services():
    from confluent_kafka.admin import AdminClient
    # Wait for Kafka
    for i in range(60):
        try:
            AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP}).list_topics(timeout=5)
            logger.info("Kafka ready.")
            break
        except Exception as e:
            logger.info(f"Waiting for Kafka ({i+1}): {e}")
            time.sleep(5)
    # Wait for Schema Registry
    for i in range(60):
        try:
            if requests.get(f"{SCHEMA_REGISTRY}/subjects", timeout=5).status_code == 200:
                logger.info("Schema Registry ready.")
                break
        except Exception as e:
            logger.info(f"Waiting for Schema Registry ({i+1}): {e}")
        time.sleep(5)
    # Wait for raw-sensors topic to exist
    for i in range(60):
        try:
            admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
            topics = admin.list_topics(timeout=5).topics
            if RAW_TOPIC in topics:
                logger.info(f"Topic '{RAW_TOPIC}' exists.")
                break
            logger.info(f"Waiting for topic '{RAW_TOPIC}' ({i+1}/60)...")
        except Exception as e:
            logger.info(f"Topic check error: {e}")
        time.sleep(5)


def fetch_schema(schema_id):
    if schema_id in schema_cache:
        return schema_cache[schema_id]
    if schema_id in INLINE_SCHEMAS:
        schema_cache[schema_id] = INLINE_SCHEMAS[schema_id]
        return INLINE_SCHEMAS[schema_id]
    try:
        r = requests.get(f"{SCHEMA_REGISTRY}/schemas/ids/{schema_id}", timeout=10)
        if r.status_code == 200:
            d = json.loads(r.json()["schema"])
            schema_cache[schema_id] = d
            return d
    except Exception as e:
        logger.warning(f"Schema fetch {schema_id}: {e}")
    return None


def deserialize(payload):
    if not payload or len(payload) < 5:
        return None
    # Try double-wrapped (outer schema_id=4 bytes wrapper from MQTT connector)
    for data in [payload, payload[5:] if len(payload) > 5 else None]:
        if not data or len(data) < 5 or data[0] != 0:
            continue
        try:
            schema_id = struct.unpack(">I", data[1:5])[0]
            schema_dict = fetch_schema(schema_id)
            if schema_dict and isinstance(schema_dict, dict) and "fields" in schema_dict:
                schema = avro.schema.parse(json.dumps(schema_dict))
                record = avro.io.DatumReader(schema).read(
                    avro.io.BinaryDecoder(io.BytesIO(data[5:])))
                record["_schema_id"] = schema_id
                return record
        except Exception:
            continue
    # Plain Avro fallback
    for sid, schema_dict in INLINE_SCHEMAS.items():
        try:
            schema = avro.schema.parse(json.dumps(schema_dict))
            record = avro.io.DatumReader(schema).read(
                avro.io.BinaryDecoder(io.BytesIO(payload)))
            if 1 <= int(record.get("sensor_id", 0)) <= 50:
                return record
        except Exception:
            continue
    return None


def run():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "acks": "all",
    })
    consumer.subscribe([RAW_TOPIC])
    logger.info(f"State service running: {RAW_TOPIC} → {STATE_TOPIC}")

    count = 0
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    logger.warning(f"Topic not ready yet, waiting...")
                    time.sleep(5)
                elif msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"Consumer error: {msg.error()}")
                continue
            try:
                record = deserialize(msg.value())
                if not record:
                    continue
                sid = record.get("sensor_id")
                if sid is None:
                    continue
                key = str(int(sid)).encode()
                producer.produce(STATE_TOPIC, key=key, value=msg.value())
                producer.poll(0)
                count += 1
                if count % 100 == 0:
                    logger.info(f"State service: forwarded {count} messages")
            except Exception as e:
                logger.error(f"Error: {e}")
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
        consumer.close()


def main():
    logger.info("=== State Management Service Starting ===")
    wait_for_services()
    run()


if __name__ == "__main__":
    main()
