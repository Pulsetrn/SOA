import json
import logging
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Lock, Thread

from cassandra import ConsistencyLevel, DriverException
from cassandra.cluster import NoHostAvailable
from cassandra.connection import ConnectionException
from cassandra.query import SimpleStatement
from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
    start_http_server,
)
from prometheus_client.core import GaugeMetricFamily

from .contract import BOOTSTRAP_SERVERS, GROUP_ID, SCHEMAS, TOPIC

PORT = 8080


class LagCollector:
    def __init__(self):
        self.lock = Lock()
        self.kafka = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": GROUP_ID,
                "enable.auto.commit": False,
            }
        )

    def read_lag(self):
        topic = self.kafka.list_topics(topic=TOPIC, timeout=1.5).topics.get(TOPIC)
        if topic is None or topic.error or not topic.partitions:
            raise RuntimeError(f"Kafka metadata for {TOPIC} is unavailable")
        partitions = [
            TopicPartition(TOPIC, index) for index in sorted(topic.partitions)
        ]
        committed = self.kafka.committed(partitions, timeout=1.5)
        lag = []
        for partition, position in zip(partitions, committed, strict=True):
            if position.error:
                raise KafkaException(position.error)
            low, high = self.kafka.get_watermark_offsets(partition, timeout=1.5)
            offset = position.offset if position.offset >= 0 else low
            lag.append((partition.partition, max(0, high - offset)))
        return lag

    def collect(self):
        metric = GaugeMetricFamily(
            "consumer_lag",
            "Kafka log end offset minus committed offset",
            labels=["partition"],
        )
        try:
            with self.lock:
                lag = self.read_lag()
        except (KafkaException, RuntimeError) as error:
            logging.warning("Could not sample Kafka lag: %s", error)
        else:
            for partition, count in lag:
                metric.add_metric([str(partition)], count)
        yield metric


class ConsumerMetrics:
    def __init__(self):
        self.registry = CollectorRegistry()
        self.registry.register(LagCollector())
        self.events = Counter(
            "events_processed_total",
            "Events that changed warehouse state",
            ["event_type"],
            registry=self.registry,
        )
        for event_type in SCHEMAS:
            self.events.labels(event_type)
        self.duration = Histogram(
            "event_processing_duration_seconds",
            "Duration of a message processing attempt",
            registry=self.registry,
        )
        self.write_errors = Counter(
            "cassandra_write_errors_total",
            "Cassandra write operations that raised an error",
            registry=self.registry,
        )


class Readiness:
    def __init__(self):
        self.kafka = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
        self.assigned = Event()
        self.session = None
        self.cassandra_probe = SimpleStatement(
            "SELECT name FROM warehouse.data_migrations WHERE name = 'initialize_event_watermarks'",
            consistency_level=ConsistencyLevel.QUORUM,
        )

    def kafka_ready(self):
        if not self.assigned.is_set():
            return False
        try:
            topic = self.kafka.list_topics(topic=TOPIC, timeout=1).topics.get(TOPIC)
        except KafkaException:
            return False
        return bool(
            topic
            and not topic.error
            and topic.partitions
            and all(partition.leader >= 0 for partition in topic.partitions.values())
        )

    def cassandra_ready(self):
        session = self.session
        if session is None:
            return False
        try:
            return session.execute(self.cassandra_probe, timeout=1).one() is not None
        except (DriverException, NoHostAvailable, ConnectionException, RuntimeError):
            return False

    def status(self):
        return {"kafka": self.kafka_ready(), "cassandra": self.cassandra_ready()}


def start_monitoring(metrics, readiness):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/health":
                status = readiness.status()
                self.respond(
                    200 if all(status.values()) else 503,
                    "application/json",
                    json.dumps(status).encode(),
                )
            elif self.path == "/metrics":
                self.respond(
                    200, CONTENT_TYPE_LATEST, generate_latest(metrics.registry)
                )
            else:
                self.send_error(404)

        def respond(self, status, content_type, body):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format, *_args):
            pass

    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    Thread(target=server.serve_forever, daemon=True).start()
    return server


def main():
    registry = CollectorRegistry()
    registry.register(LagCollector())
    start_http_server(PORT, registry=registry)
    Event().wait()


if __name__ == "__main__":
    main()
