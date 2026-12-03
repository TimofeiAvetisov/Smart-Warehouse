import base64
import json
import logging
import signal
from datetime import datetime, timezone
from threading import Event, Thread
from time import sleep

from cassandra import InvalidRequest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from events import BROKER, DLQ, GROUP, TOPIC, InvalidEvent, decode, publish
from monitor import DURATION, PROCESSED, monitor
from storage import CASSANDRA_ERRORS, Store, connect

LOG = logging.getLogger("warehouse")
RETRY_ERRORS = CASSANDRA_ERRORS + (KafkaException, OSError)


def commit(consumer, message):
    for partition in consumer.commit(message=message, asynchronous=False):
        if partition.error is not None:
            raise KafkaException(partition.error)


def process(store, producer, message):
    event = None
    try:
        event, version = decode(message.value())
        status = store.apply(event, version)
    except (InvalidEvent, InvalidRequest) as error:
        payload = {
            "original_event": event,
            "error_reason": str(error),
            "error_code": "VALIDATION_ERROR" if isinstance(error, InvalidEvent) else "CASSANDRA_REQUEST_ERROR",
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "kafka_metadata": {"partition": message.partition(), "offset": message.offset()},
        }
        if event is None and message.value() is not None:
            payload["original_event_base64"] = base64.b64encode(message.value()).decode()
        publish(producer, DLQ, message.key(), json.dumps(payload).encode())
        status = "dlq"
    if status == "applied":
        PROCESSED.labels(event["event_type"]).inc()
    LOG.info("status=%s event_id=%s event_type=%s offset=%s partition=%s",
             status, event["event_id"] if event else None, event["event_type"] if event else None,
             message.offset(), message.partition())


def consume(store, consumer, producer, stop):
    consumer.subscribe([TOPIC])
    while not stop.is_set():
        message = consumer.poll(1)
        if message is None:
            continue
        if message.error():
            LOG.warning("Kafka: %s", message.error())
            continue
        try:
            with DURATION.time():
                process(store, producer, message)
            commit(consumer, message)
        except RETRY_ERRORS as error:
            LOG.warning("Retrying partition=%s offset=%s: %s", message.partition(), message.offset(), error)
            consumer.seek(TopicPartition(TOPIC, message.partition(), message.offset()))
            sleep(1)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    with connect() as cluster:
        store = Store(cluster.connect())
        consumer = Consumer({
            "bootstrap.servers": BROKER,
            "group.id": GROUP,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        })
        producer = Producer({
            "bootstrap.servers": BROKER,
            "enable.idempotence": True,
            "delivery.timeout.ms": 5000,
        })
        try:
            Thread(target=monitor, args=(8082, store), daemon=True).start()
            consume(store, consumer, producer, stop)
        finally:
            consumer.close()


if __name__ == "__main__":
    main()
