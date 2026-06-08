# Smart Factory IoT Monitoring Pipeline

A production-grade IoT data pipeline built on Apache Kafka for ingesting, processing, and monitoring sensor telemetry from a simulated smart factory. The system demonstrates Kafka Connect, Avro Schema Registry, Dead Letter Queue patterns, and log compaction — all orchestrated via Docker Compose.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Data Flow](#data-flow)
3. [Project Structure](#project-structure)
4. [Prerequisites](#prerequisites)
5. [Quick Start](#quick-start)
6. [Service Reference](#service-reference)
7. [API Reference](#api-reference)
8. [Verification Guide](#verification-guide)
9. [Troubleshooting](#troubleshooting)
10. [Design Decisions](#design-decisions)

---

## Architecture Overview

```
MQTT Broker (Mosquitto)
       ↑
Sensor Simulator (Python)
  - 50 sensors, 1 msg/sec
  - 90% valid Avro (v1/v2/v3)
  - 10% malformed payloads

       ↓
Kafka Connect (MQTT Source Connector)
  - Reads from factory/line/#
  - Avro validation via Schema Registry
  - Valid → raw-sensors topic
  - Invalid → sensor-dlq topic (DLQ)

       ↓                         ↓
raw-sensors topic           sensor-dlq topic
  - Avro messages               - Malformed messages
  - Schema v1/v2/v3             + error headers

       ↓                         ↓
State Service              DLQ Processor
  key=sensor_id               - Attempts recovery
       ↓                       - Republishes to raw-sensors
sensor-current-state
  (log-compacted topic)
  - Latest state per sensor

       ↓
Dashboard (FastAPI + WebSocket + Chart.js)
  - 5×10 Sensor Grid
  - DLQ Monitor
  - Schema Version Chart
  - Sensor History Modal
```

---

## Data Flow

1. **Sensor Simulator** generates readings for 50 sensors. Each message is Avro-serialized (using the Confluent wire format: `0x00 + 4-byte schema ID + Avro bytes`) and published to MQTT topics like `factory/line/1/sensor/42`. Approximately 10% of messages are intentionally malformed.

2. **Kafka Connect** (MQTT Source Connector) subscribes to `factory/line/#` and pulls messages into Kafka. The `AvroConverter` validates each message against the Schema Registry.
   - Valid messages → `raw-sensors` topic
   - Invalid messages → `sensor-dlq` topic (with error context headers)

3. **DLQ Processor** consumes `sensor-dlq`, logs error details, attempts JSON recovery, and republishes corrected messages to `raw-sensors`.

4. **State Service** reads `raw-sensors` and produces to `sensor-current-state` using `sensor_id` as the message key. Log compaction automatically retains only the latest reading per sensor.

5. **Dashboard** consumes from all three topics and serves a real-time web UI on port 8000.

---

## Avro Schema Versions

| Version | Fields | Compatibility |
|---------|--------|--------------|
| v1 | `sensor_id`, `temperature`, `timestamp` | Baseline |
| v2 | + `humidity` (default: 0.0) | BACKWARD compatible |
| v3 | `temp_celsius` instead of `temperature` | Breaking change |

All three versions are registered to the subject `raw-sensors-value` in the Schema Registry. Compatibility is set to `NONE` to allow all three versions.

---

## Project Structure

```
smart-factory/
├── docker-compose.yml          # Full stack orchestration
├── .env.example                # Environment variable documentation
├── .gitignore
├── README.md
│
├── schemas/                    # Avro schema definitions
│   ├── sensor_v1.avsc
│   ├── sensor_v2.avsc
│   └── sensor_v3.avsc
│
├── sensor-simulator/           # IoT data producer
│   ├── Dockerfile
│   ├── requirements.txt
│   └── simulator.py
│
├── dlq-processor/              # Dead Letter Queue consumer
│   ├── Dockerfile
│   ├── requirements.txt
│   └── processor.py
│
├── dashboard/                  # Monitoring dashboard
│   ├── Dockerfile
│   ├── backend/
│   │   ├── main.py             # FastAPI server
│   │   └── requirements.txt
│   └── frontend/
│       └── index.html          # Single-page dashboard UI
│
├── kafka-connect/
│   └── mqtt-connector.json     # Connector configuration
│
├── mosquitto/
│   └── config/
│       └── mosquitto.conf      # MQTT broker config
│
└── scripts/
    ├── Dockerfile
    ├── init.py                 # Pipeline initializer
    └── state_service.py        # Log-compacted state writer
```

---

## Prerequisites

- **Docker** 24.x or later
- **Docker Compose** v2.x or later (`docker compose` CLI)
- At least **8 GB RAM** allocated to Docker
- Ports **8000, 8081, 8083, 1883, 9092** available on your host

---

## Quick Start

### 1. Clone the repository

```bash
git clone <your-repo-url>
cd smart-factory
```

### 2. Copy environment file (optional)

```bash
cp .env.example .env
# Edit .env if you need to change any defaults
```

### 3. Start the entire stack

```bash
docker-compose up --build
```

This single command will:
- Start Zookeeper and Kafka
- Start Schema Registry
- Start Mosquitto MQTT broker
- Build and start Kafka Connect (installs MQTT plugin automatically)
- Run `pipeline-init` to register schemas, create topics, deploy the connector
- Build and start the Sensor Simulator, DLQ Processor, State Service, and Dashboard

### 4. Wait for healthy state

All services have health checks. The stack is fully operational when you see:

```
pipeline-init     | ✓ Initialization complete!
sensor-simulator  | Starting sensor simulation: 50 sensors...
dlq-processor     | Subscribed to DLQ topic: sensor-dlq
```

This typically takes **3–5 minutes** on first run (Kafka Connect installs the plugin).

### 5. Open the dashboard

Navigate to: **http://localhost:8000**

---

## Service Reference

| Service | Port | Description |
|---------|------|-------------|
| Dashboard | 8000 | Web UI + REST API |
| Schema Registry | 8081 | Avro schema management |
| Kafka Connect | 8083 | Connector management REST API |
| Kafka | 9092 | Message broker |
| MQTT Broker | 1883 | IoT ingestion point |

---

## API Reference

### Dashboard REST API (port 8000)

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/sensors` | GET | Current state of all 50 sensors |
| `/api/sensors/{id}/history` | GET | Last N readings for a sensor |
| `/api/dlq` | GET | DLQ count + recent messages |
| `/api/schema-versions` | GET | Message counts per schema version |
| `/api/health` | GET | Health check |
| `/ws` | WebSocket | Real-time updates every 2 seconds |

### Schema Registry (port 8081)

```bash
# List all registered subjects
curl http://localhost:8081/subjects

# List versions for raw-sensors-value
curl http://localhost:8081/subjects/raw-sensors-value/versions

# Get a specific version
curl http://localhost:8081/subjects/raw-sensors-value/versions/1

# Get schema by ID
curl http://localhost:8081/schemas/ids/1
```

### Kafka Connect (port 8083)

```bash
# List connectors
curl http://localhost:8083/connectors

# Get connector status
curl http://localhost:8083/connectors/mqtt-source-factory-1/status

# Get connector config
curl http://localhost:8083/connectors/mqtt-source-factory-1/config

# Restart a connector
curl -X POST http://localhost:8083/connectors/mqtt-source-factory-1/restart
```

---

## Verification Guide

### Requirement 1: All services healthy

```bash
docker-compose ps
# All services should show "healthy" or "running"
```

### Requirement 2: Schemas registered

```bash
curl http://localhost:8081/subjects/raw-sensors-value/versions
# Expected: [1, 2, 3]

curl http://localhost:8081/subjects/raw-sensors-value/versions/1
# Check: contains "sensor_id", "temperature", "timestamp"

curl http://localhost:8081/subjects/raw-sensors-value/versions/2
# Check: adds "humidity" field

curl http://localhost:8081/subjects/raw-sensors-value/versions/3
# Check: "temp_celsius" instead of "temperature"
```

### Requirement 3: MQTT connector running

```bash
curl http://localhost:8083/connectors
# Expected: ["mqtt-source-factory-1"]

curl http://localhost:8083/connectors/mqtt-source-factory-1/status
# Expected: connector state = RUNNING

curl http://localhost:8083/connectors/mqtt-source-factory-1/config | jq .
# Check: value.converter = io.confluent.connect.avro.AvroConverter
# Check: errors.tolerance = all
# Check: errors.deadletterqueue.topic.name = sensor-dlq
```

### Requirement 4 & 5: Messages on raw-sensors and sensor-dlq

```bash
# Install kafkacat if available, or use docker exec
docker exec -it kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic raw-sensors \
  --from-beginning \
  --max-messages 5

docker exec -it kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic sensor-dlq \
  --from-beginning \
  --max-messages 5
```

### Requirement 6: Log-compacted topic

```bash
docker exec -it kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic sensor-current-state
# Look for: cleanup.policy=compact
```

### Requirement 7: Dashboard elements

Open http://localhost:8000 in a browser. The following `data-testid` attributes must be present:

| Element | data-testid |
|---------|-------------|
| Sensor grid container | `sensor-grid` |
| Individual sensor tiles | `sensor-tile-1` through `sensor-tile-50` |
| DLQ message count | `dlq-message-count` |
| Schema version chart container | `schema-version-chart` |

### Requirement 8: .env.example

```bash
ls .env.example  # File exists at repo root
cat .env.example # Contains all required env vars
```

---

## Troubleshooting

### Kafka Connect fails to start / connector in FAILED state

```bash
# Check connector status and error
curl http://localhost:8083/connectors/mqtt-source-factory-1/status | jq .

# Check Connect worker logs
docker logs kafka-connect --tail 100

# Restart the connector
curl -X POST http://localhost:8083/connectors/mqtt-source-factory-1/restart
```

### Schema registration fails

```bash
# Check Schema Registry is healthy
curl http://localhost:8081/

# Re-run the init container
docker-compose run pipeline-init
```

### Dashboard shows no data

The dashboard starts consuming from Kafka in real time. Give it 1–2 minutes after the simulator starts. Check:

```bash
docker logs dashboard --tail 50
docker logs sensor-simulator --tail 50
```

### Port conflicts

If any port is already in use, edit `docker-compose.yml` and change the host-side port mapping (left side of `:`):

```yaml
ports:
  - "9093:9092"  # Use 9093 on host instead of 9092
```

### Slow startup

Kafka Connect takes time to download the MQTT plugin on first run. Subsequent startups are faster because Docker caches the image layer.

---

## Design Decisions

**Why `NONE` compatibility for Schema Registry?**
The v3 schema (renaming `temperature` → `temp_celsius`) is a breaking change by definition. Since the task requires all three versions to be registered and verified, we set compatibility to `NONE` to allow registration of breaking schemas. In production, you would handle this with schema aliases or a migration strategy.

**Why Python for services?**
Python offers the fastest development cycle for data engineering scripts. The `confluent-kafka` library is a thin wrapper around `librdkafka` (C), providing production-grade performance.

**Why FastAPI for the dashboard backend?**
FastAPI gives us native async WebSocket support, auto-generated API docs, and excellent performance — ideal for a real-time dashboard that needs to serve both REST and WebSocket clients simultaneously.

**Why is the sensor-current-state topic log-compacted?**
Log compaction turns the topic into an efficient key-value store where each `sensor_id` key always maps to the latest reading. This is far more efficient than scanning all historical messages to find current state.

**Why Confluent wire format for Avro?**
The Confluent wire format (`0x00 + 4-byte schema ID + Avro payload`) is the standard format used by `AvroConverter` in Kafka Connect. Using it in the simulator ensures the connector can deserialize messages correctly and look up the schema from the registry.
