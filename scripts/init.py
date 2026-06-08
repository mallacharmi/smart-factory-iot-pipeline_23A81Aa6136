#!/usr/bin/env python3
"""
Pipeline Initialization Script
- Waits for all services
- Creates Kafka topics with correct configs
- Registers 3 Avro schema versions
- Deploys MQTT Source Connector
Runs once at startup, then exits 0.
"""
import time, json, sys, os, logging, requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("init")

SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
KAFKA_CONNECT_URL   = os.environ.get("KAFKA_CONNECT_URL",   "http://kafka-connect:8083")
KAFKA_BOOTSTRAP     = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SUBJECT             = "raw-sensors-value"

SCHEMAS = [
    ("v1", json.dumps({"type":"record","name":"SensorReading","namespace":"com.factory.sensors","fields":[
        {"name":"sensor_id","type":"long"},{"name":"temperature","type":"double"},
        {"name":"timestamp","type":"long","logicalType":"timestamp-millis"}]})),
    ("v2", json.dumps({"type":"record","name":"SensorReading","namespace":"com.factory.sensors","fields":[
        {"name":"sensor_id","type":"long"},{"name":"temperature","type":"double"},
        {"name":"humidity","type":"double","default":0.0},
        {"name":"timestamp","type":"long","logicalType":"timestamp-millis"}]})),
    ("v3", json.dumps({"type":"record","name":"SensorReading","namespace":"com.factory.sensors","fields":[
        {"name":"sensor_id","type":"long"},{"name":"temp_celsius","type":"double"},
        {"name":"humidity","type":"double","default":0.0},
        {"name":"timestamp","type":"long","logicalType":"timestamp-millis"}]})),
]

CONNECTOR = {
    "name": "mqtt-source-factory-1",
    "config": {
        "connector.class": "io.confluent.connect.mqtt.MqttSourceConnector",
        "tasks.max": "1",
        "mqtt.server.uri": "tcp://mqtt-broker:1883",
        "mqtt.topics": "factory/line/#",
        "kafka.topic": "raw-sensors",
        "key.converter": "org.apache.kafka.connect.storage.StringConverter",
        "value.converter": "io.confluent.connect.avro.AvroConverter",
        "value.converter.schema.registry.url": SCHEMA_REGISTRY_URL,
        "errors.tolerance": "all",
        "errors.log.enable": "true",
        "errors.log.include.messages": "true",
        "errors.deadletterqueue.topic.name": "sensor-dlq",
        "errors.deadletterqueue.topic.replication.factor": "1",
        "errors.deadletterqueue.context.headers.enable": "true",
        "confluent.topic.bootstrap.servers": KAFKA_BOOTSTRAP,
        "confluent.topic.replication.factor": "1",
    }
}


def wait_http(url, name, max_retries=60, delay=5):
    logger.info(f"Waiting for {name} at {url} ...")
    for i in range(max_retries):
        try:
            r = requests.get(url, timeout=5)
            if r.status_code < 500:
                logger.info(f"✓ {name} ready")
                return
        except Exception as e:
            logger.info(f"  {name} not ready ({i+1}/{max_retries}): {e}")
        time.sleep(delay)
    logger.error(f"✗ {name} never became ready")
    sys.exit(1)


def create_topics():
    from confluent_kafka.admin import AdminClient, NewTopic
    logger.info("Creating Kafka topics...")
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    # Wait for Kafka
    for i in range(30):
        try:
            existing = set(admin.list_topics(timeout=5).topics.keys())
            break
        except Exception as e:
            logger.info(f"  Kafka not ready for admin ({i+1}): {e}")
            time.sleep(5)

    desired = [
        NewTopic("raw-sensors", num_partitions=3, replication_factor=1),
        NewTopic("sensor-dlq", num_partitions=1, replication_factor=1),
        NewTopic("sensor-current-state", num_partitions=3, replication_factor=1,
                 config={"cleanup.policy": "compact",
                         "segment.ms": "100",
                         "min.cleanable.dirty.ratio": "0.01"}),
    ]
    to_create = [t for t in desired if t.topic not in existing]
    if not to_create:
        logger.info("✓ All topics already exist")
        return
    results = admin.create_topics(to_create, operation_timeout=30)
    for topic, future in results.items():
        try:
            future.result()
            logger.info(f"✓ Created topic: {topic}")
        except Exception as e:
            if "TOPIC_ALREADY_EXISTS" in str(e):
                logger.info(f"  Topic exists: {topic}")
            else:
                logger.error(f"✗ Failed to create topic {topic}: {e}")


def register_schemas():
    logger.info(f"Registering schemas for subject: {SUBJECT}")
    # Set compatibility to NONE to allow all 3 versions including breaking v3
    requests.put(
        f"{SCHEMA_REGISTRY_URL}/config/{SUBJECT}",
        json={"compatibility": "NONE"},
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        timeout=10
    )
    # Check existing
    try:
        existing = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects/{SUBJECT}/versions", timeout=10).json()
        if isinstance(existing, list) and len(existing) >= 3:
            logger.info(f"✓ Schemas already registered: {existing}")
            return
    except Exception:
        pass

    for label, schema_str in SCHEMAS:
        r = requests.post(
            f"{SCHEMA_REGISTRY_URL}/subjects/{SUBJECT}/versions",
            json={"schema": schema_str},
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
            timeout=15
        )
        if r.status_code in (200, 201):
            logger.info(f"✓ Registered schema {label} (id={r.json().get('id')})")
        elif r.status_code == 409:
            logger.info(f"  Schema {label} already exists")
        else:
            logger.error(f"✗ Failed {label}: {r.status_code} {r.text}")
            sys.exit(1)

    versions = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects/{SUBJECT}/versions", timeout=10).json()
    logger.info(f"✓ Schema versions in registry: {versions}")


def deploy_connector():
    name = CONNECTOR["name"]
    logger.info(f"Deploying connector: {name}")

    # Check if already exists and running
    r = requests.get(f"{KAFKA_CONNECT_URL}/connectors/{name}", timeout=10)
    if r.status_code == 200:
        status = requests.get(f"{KAFKA_CONNECT_URL}/connectors/{name}/status", timeout=10).json()
        state = status.get("connector", {}).get("state", "UNKNOWN")
        logger.info(f"✓ Connector already exists, state={state}")
        if state == "FAILED":
            requests.post(f"{KAFKA_CONNECT_URL}/connectors/{name}/restart", timeout=10)
            logger.info("  Restarted failed connector")
        return

    r = requests.post(
        f"{KAFKA_CONNECT_URL}/connectors",
        json=CONNECTOR,
        headers={"Content-Type": "application/json"},
        timeout=30
    )
    if r.status_code in (200, 201):
        logger.info(f"✓ Connector '{name}' created successfully")
    else:
        logger.error(f"✗ Connector creation failed: {r.status_code} {r.text}")
        # Don't exit — connector may fail if plugin not installed yet
        # It will be retried on restart


def main():
    logger.info("=" * 55)
    logger.info("  Smart Factory Pipeline Initialization")
    logger.info("=" * 55)

    wait_http(f"{SCHEMA_REGISTRY_URL}/subjects", "Schema Registry")
    wait_http(f"{KAFKA_CONNECT_URL}/", "Kafka Connect")

    create_topics()
    register_schemas()
    deploy_connector()

    logger.info("=" * 55)
    logger.info("  ✓ Initialization complete!")
    logger.info("=" * 55)


if __name__ == "__main__":
    main()
