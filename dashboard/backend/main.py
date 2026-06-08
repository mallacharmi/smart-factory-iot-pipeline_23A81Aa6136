#!/usr/bin/env python3
"""
Smart Factory Dashboard Backend - Final fixed version
Handles double-wrapped Confluent Avro from MQTT connector:
  Outer: [0x00][schema_id=4 'bytes'][inner_confluent_avro]
  Inner: [0x00][schema_id=1/2/3][actual_sensor_avro_data]
"""
import os, time, json, struct, asyncio, logging, threading, io
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Dict, Optional
import requests, avro.schema, avro.io
from confluent_kafka import Consumer, KafkaError
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
logger = logging.getLogger("dashboard")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL     = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
RAW_SENSORS_TOPIC       = os.environ.get("RAW_SENSORS_TOPIC", "raw-sensors")
DLQ_TOPIC               = os.environ.get("DLQ_TOPIC", "sensor-dlq")
NUM_SENSORS             = int(os.environ.get("NUM_SENSORS", "50"))

app = FastAPI(title="Smart Factory Dashboard API")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

sensor_current_state: Dict[int, Dict] = {}
sensor_history: Dict[int, deque] = defaultdict(lambda: deque(maxlen=100))
dlq_messages: deque = deque(maxlen=200)
dlq_count: int = 0
schema_version_counts: Dict[str, int] = {"v1": 0, "v2": 0, "v3": 0}
schema_cache: Dict[int, dict] = {}
state_lock = threading.Lock()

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

def wait_for_kafka():
    from confluent_kafka.admin import AdminClient
    for i in range(60):
        try:
            AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS}).list_topics(timeout=5)
            logger.info("Kafka ready."); return
        except: time.sleep(5)

def wait_for_schema_registry():
    for i in range(60):
        try:
            if requests.get(f"{SCHEMA_REGISTRY_URL}/subjects", timeout=5).status_code == 200:
                logger.info("Schema Registry ready."); return
        except: pass
        time.sleep(5)

def fetch_schema(schema_id: int):
    if schema_id in schema_cache:
        return schema_cache[schema_id]
    if schema_id in INLINE_SCHEMAS:
        schema_cache[schema_id] = INLINE_SCHEMAS[schema_id]
        return INLINE_SCHEMAS[schema_id]
    try:
        r = requests.get(f"{SCHEMA_REGISTRY_URL}/schemas/ids/{schema_id}", timeout=10)
        if r.status_code == 200:
            d = json.loads(r.json()["schema"])
            schema_cache[schema_id] = d
            return d
    except Exception as e:
        logger.warning(f"Schema fetch {schema_id}: {e}")
    return None

def avro_decode(schema_dict, data: bytes):
    schema = avro.schema.parse(json.dumps(schema_dict))
    return avro.io.DatumReader(schema).read(avro.io.BinaryDecoder(io.BytesIO(data)))

def extract_inner(payload: bytes) -> Optional[bytes]:
    """
    The MQTT connector double-wraps:
      payload = [0x00][4-byte outer_schema_id=4][inner_confluent_avro_bytes]
    Returns inner bytes (the simulator's original Confluent Avro message).
    """
    if not payload or len(payload) < 5:
        return None
    if payload[0] == 0:
        outer_id = struct.unpack(">I", payload[1:5])[0]
        if outer_id == 4:
            # Inner starts at byte 5 and is itself Confluent Avro
            return payload[5:]
        else:
            # Not double-wrapped, treat whole thing as Confluent Avro
            return payload
    return payload

def deserialize(payload: bytes) -> Optional[dict]:
    if not payload:
        return None

    # Try direct Confluent Avro first (handles non-double-wrapped)
    for data in [payload, extract_inner(payload)]:
        if not data or len(data) < 5:
            continue
        if data[0] != 0:
            continue
        try:
            schema_id = struct.unpack(">I", data[1:5])[0]
            schema_dict = fetch_schema(schema_id)
            if schema_dict and isinstance(schema_dict, dict) and "fields" in schema_dict:
                record = avro_decode(schema_dict, data[5:])
                record["_schema_id"] = schema_id
                fields = {f["name"] for f in schema_dict["fields"]}
                record["_version"] = 3 if "temp_celsius" in fields else (2 if "humidity" in fields else 1)
                return record
        except Exception:
            continue

    # Plain Avro fallback
    for v, schema_dict in INLINE_SCHEMAS.items():
        try:
            record = avro_decode(schema_dict, payload)
            sid = record.get("sensor_id")
            temp = record.get("temperature", record.get("temp_celsius", None))
            if sid and 1 <= int(sid) <= 50 and temp and -50 < float(temp) < 200:
                record["_schema_id"] = v
                record["_version"] = v
                return record
        except Exception:
            continue

    # JSON fallback
    try:
        d = json.loads(payload.decode("utf-8", errors="replace"))
        if isinstance(d, dict) and "sensor_id" in d:
            d["_version"] = 1
            return d
    except Exception:
        pass
    return None

def normalize(record: dict) -> dict:
    temp = record.get("temperature", record.get("temp_celsius"))
    return {
        "sensor_id": int(record["sensor_id"]),
        "temperature": float(temp) if temp is not None else None,
        "humidity": float(record["humidity"]) if record.get("humidity") is not None else None,
        "timestamp": record.get("timestamp"),
        "_schema_id": record.get("_schema_id"),
        "_version": record.get("_version", 1),
    }

def make_consumer(group_id):
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })

def raw_sensors_consumer_thread():
    consumer = make_consumer("dashboard-raw-v6")
    consumer.subscribe([RAW_SENSORS_TOPIC])
    logger.info(f"Raw consumer → {RAW_SENSORS_TOPIC}")
    count, fail = 0, 0
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"Raw error: {msg.error()}")
                continue
            try:
                record = deserialize(msg.value())
                if record is None:
                    fail += 1
                    continue
                n = normalize(record)
                sid = n["sensor_id"]
                v = n["_version"]
                with state_lock:
                    sensor_current_state[sid] = n
                    sensor_history[sid].append(n)
                    vkey = f"v{v}"
                    if vkey in schema_version_counts:
                        schema_version_counts[vkey] += 1
                count += 1
                if count % 200 == 0:
                    logger.info(f"Raw: {count} ok, {fail} fail | active={len(sensor_current_state)} | {schema_version_counts}")
            except Exception as e:
                logger.error(f"Raw msg err: {e}", exc_info=True)
    finally:
        consumer.close()

def dlq_consumer_thread():
    global dlq_count
    consumer = make_consumer("dashboard-dlq-v6")
    consumer.subscribe([DLQ_TOPIC])
    logger.info(f"DLQ consumer → {DLQ_TOPIC}")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None: continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"DLQ error: {msg.error()}")
                continue
            try:
                headers = {}
                if msg.headers():
                    for k, v in msg.headers():
                        try: headers[k] = v.decode("utf-8") if v else ""
                        except: pass
                raw = msg.value()
                try: preview = (raw or b"")[:100].decode("utf-8", errors="replace")
                except: preview = ""
                with state_lock:
                    dlq_messages.appendleft({
                        "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
                        "partition": msg.partition(), "offset": msg.offset(),
                        "payload_preview": preview,
                        "error_class": headers.get("kafka.connect.errors.exception.class.name","Unknown").split(".")[-1],
                        "error_message": headers.get("kafka.connect.errors.exception.message","")[:200],
                    })
                    dlq_count += 1
            except Exception as e:
                logger.error(f"DLQ msg err: {e}")
    finally:
        consumer.close()

@app.get("/api/sensors")
def get_all_sensors():
    with state_lock:
        return [sensor_current_state.get(i, {"sensor_id": i, "temperature": None,
                "humidity": None, "timestamp": None, "_schema_id": None})
                for i in range(1, NUM_SENSORS + 1)]

@app.get("/api/sensors/{sensor_id}/history")
def get_history(sensor_id: int, limit: int = 20):
    with state_lock:
        return list(sensor_history.get(sensor_id, []))[-limit:]

@app.get("/api/dlq")
def get_dlq():
    with state_lock:
        return {"count": dlq_count, "recent_messages": list(dlq_messages)[:20]}

@app.get("/api/schema-versions")
def get_schema_versions():
    with state_lock:
        return dict(schema_version_counts)

@app.get("/api/health")
def health():
    with state_lock:
        return {"status": "ok", "sensors_active": len(sensor_current_state),
                "timestamp": int(datetime.now(timezone.utc).timestamp()*1000)}

@app.websocket("/ws")
async def ws_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            with state_lock:
                snap = {"type": "update",
                        "sensors": {str(k): v for k, v in sensor_current_state.items()},
                        "dlq_count": dlq_count,
                        "schema_versions": dict(schema_version_counts)}
            await websocket.send_json(snap)
            await asyncio.sleep(2)
    except Exception:
        pass

static_dir = "/app/static"
if os.path.exists(static_dir):
    app.mount("/", StaticFiles(directory=static_dir, html=True), name="static")

@app.on_event("startup")
def startup():
    logger.info("Dashboard starting...")
    wait_for_kafka()
    wait_for_schema_registry()
    for fn, name in [(raw_sensors_consumer_thread, "raw"), (dlq_consumer_thread, "dlq")]:
        threading.Thread(target=fn, daemon=True, name=name).start()
    logger.info("Consumer threads started.")