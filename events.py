import json
import struct
from functools import lru_cache
from io import BytesIO
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from confluent_kafka import KafkaException
from fastavro import parse_schema, schemaless_reader, schemaless_writer

TOPIC = "warehouse-events"
DLQ = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
BROKER = "kafka:29092"
REGISTRY = "http://schema-registry:8081"
SUBJECT = f"{TOPIC}-value"
EVENT_TYPES = (
    "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED",
    "PRODUCT_RESERVED", "PRODUCT_RELEASED", "INVENTORY_COUNTED",
    "ORDER_CREATED", "ORDER_COMPLETED",
)


class InvalidEvent(ValueError):
    pass


def registry_request(path, method="GET", data=None):
    body = json.dumps(data).encode() if data is not None else None
    request = Request(
        REGISTRY + path, data=body, method=method,
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
    )
    with urlopen(request, timeout=5) as response:
        return json.load(response)


def register_schemas():
    registry_request(f"/config/{SUBJECT}", "PUT", {"compatibility": "BACKWARD"})
    schemas = {}
    for path in sorted(Path(__file__).with_name("schemas").glob("warehouse-event-v*.avsc")):
        version = int(path.stem.rsplit("-v", 1)[1])
        raw_schema = path.read_text(encoding="utf-8")
        registered = registry_request(
            f"/subjects/{SUBJECT}/versions", "POST", {"schema": raw_schema},
        )
        schemas[version] = registered["id"], parse_schema(json.loads(raw_schema))
    return schemas


@lru_cache
def writer_schema(schema_id):
    try:
        result = registry_request(f"/schemas/ids/{schema_id}")
    except HTTPError as error:
        if error.code == 404:
            raise InvalidEvent(f"Unknown Avro schema ID: {schema_id}") from error
        raise
    schema = json.loads(result["schema"])
    if not isinstance(schema, dict) or schema.get("name") not in ("WarehouseEvent", "warehouse.WarehouseEvent"):
        raise InvalidEvent(f"Unexpected Avro schema: {schema_id}")
    version = 2 if any(field["name"] == "supplier_id" for field in schema["fields"]) else 1
    return parse_schema(schema), version


def encode(event, schema_id, schema):
    buffer = BytesIO()
    buffer.write(struct.pack(">BI", 0, schema_id))
    schemaless_writer(buffer, schema, event)
    return buffer.getvalue()


def decode(payload):
    if not payload or len(payload) < 5 or payload[0] != 0:
        raise InvalidEvent("Invalid Avro message header")
    schema_id = struct.unpack_from(">I", payload, 1)[0]
    schema, version = writer_schema(schema_id)
    try:
        event = schemaless_reader(BytesIO(payload[5:]), schema)
    except (EOFError, ValueError, IndexError, OverflowError) as error:
        raise InvalidEvent(f"Invalid Avro payload: {error}") from error
    return event, version


def publish(producer, topic, key, value):
    result = []
    producer.produce(topic, key=key, value=value,
                     on_delivery=lambda error, message: result.append(error))
    if producer.flush(6):
        raise KafkaException(f"Delivery timed out: {topic}")
    if result[0] is not None:
        raise KafkaException(result[0])
