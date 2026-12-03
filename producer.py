import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from time import time
from uuid import uuid4

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from events import BROKER, DLQ, TOPIC, encode, publish, register_schemas


def create_topics():
    admin = AdminClient({"bootstrap.servers": BROKER})
    topics = [NewTopic(name, num_partitions=1, replication_factor=1) for name in (TOPIC, DLQ)]
    for future in admin.create_topics(topics, request_timeout=15).values():
        try:
            future.result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


class Handler(BaseHTTPRequestHandler):
    def send_json(self, status, result):
        body = json.dumps(result).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self.send_json(200, {"status": "ok"})
        else:
            self.send_error(404)

    def do_POST(self):
        if self.path != "/events":
            self.send_error(404)
            return
        try:
            event = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            version = event.pop("schema_version", 1)
            schema_id, schema = self.server.schemas[version]
            event.setdefault("event_id", str(uuid4()))
            event.setdefault("timestamp", int(time() * 1000))
            value = encode(event, schema_id, schema)
            key = event.get("order_id") or event.get("product_id") or event["event_id"]
        except (AttributeError, KeyError, TypeError, ValueError, OverflowError) as error:
            self.send_json(400, {"error": str(error)})
            return
        try:
            publish(self.server.producer, TOPIC, key, value)
        except KafkaException as error:
            self.send_json(503, {"error": str(error)})
            return
        self.send_json(202, {"event_id": event["event_id"], "schema_version": version})


def main():
    create_topics()
    schemas = register_schemas()
    with HTTPServer(("0.0.0.0", 8080), Handler) as server:
        server.schemas = schemas
        server.producer = Producer({
            "bootstrap.servers": BROKER,
            "enable.idempotence": True,
            "delivery.timeout.ms": 5000,
        })
        server.serve_forever()


if __name__ == "__main__":
    main()
