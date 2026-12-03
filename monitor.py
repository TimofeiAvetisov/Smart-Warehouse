from wsgiref.simple_server import WSGIRequestHandler, make_server

from cassandra import DriverException
from cassandra.cluster import NoHostAvailable
from confluent_kafka import Consumer, KafkaException, TopicPartition
from prometheus_client import CollectorRegistry, Counter, Histogram, make_wsgi_app
from prometheus_client.core import GaugeMetricFamily

from events import BROKER, EVENT_TYPES, GROUP, TOPIC

METRICS = CollectorRegistry()
PROCESSED = Counter("events_processed_total", "Applied warehouse events", ["event_type"], registry=METRICS)
DURATION = Histogram("event_processing_duration_seconds", "Warehouse event processing time", registry=METRICS)
WRITE_ERRORS = Counter("cassandra_write_errors_total", "Failed Cassandra writes", registry=METRICS)
for event_type in EVENT_TYPES:
    PROCESSED.labels(event_type)


class Lag:
    def __init__(self):
        self.client = Consumer({
            "bootstrap.servers": BROKER,
            "group.id": GROUP,
            "enable.auto.commit": False,
        })

    def partitions(self):
        topic = self.client.list_topics(TOPIC, timeout=2).topics.get(TOPIC)
        if topic is None:
            raise KafkaException(f"Topic unavailable: {TOPIC}")
        if topic.error is not None:
            raise KafkaException(topic.error)
        return [TopicPartition(TOPIC, number) for number in topic.partitions]

    def collect(self):
        metric = GaugeMetricFamily("consumer_lag", "Latest offset minus committed offset", labels=["partition"])
        try:
            offsets = self.client.committed(self.partitions(), timeout=2)
            for partition in offsets:
                if partition.error is not None:
                    continue
                low, high = self.client.get_watermark_offsets(partition, timeout=2)
                committed = max(low, partition.offset)
                metric.add_metric([str(partition.partition)], max(0, high - committed))
        except KafkaException:
            pass
        yield metric


class Handler(WSGIRequestHandler):
    def log_message(self, format, *args):
        pass


def monitor(port, store=None):
    lag = Lag()
    registry = METRICS if store else CollectorRegistry()
    registry.register(lag)
    metrics_app = make_wsgi_app(registry)

    def app(environ, start_response):
        if environ["PATH_INFO"] == "/metrics":
            return metrics_app(environ, start_response)
        if environ["PATH_INFO"] != "/health" or store is None:
            start_response("404 Not Found", [("Content-Type", "text/plain")])
            return [b"Not found\n"]
        try:
            lag.partitions()
            store.health()
        except (KafkaException, DriverException, NoHostAvailable):
            start_response("503 Service Unavailable", [("Content-Type", "text/plain")])
            return [b"Unavailable\n"]
        start_response("200 OK", [("Content-Type", "text/plain")])
        return [b"OK\n"]

    with make_server("0.0.0.0", port, app, handler_class=Handler) as server:
        server.serve_forever()


if __name__ == "__main__":
    monitor(8083)
