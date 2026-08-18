# Lew Xin Yi

import signal

from ingestion.event_builder import EventBuilder
from ingestion.http_client import HttpClient
from ingestion.ingestion_config import IngestionConfig
from ingestion.ingestion_runner import IngestionRunner
from ingestion.jooble_ingestor import JoobleIngestor
from ingestion.kafka_event_producer import KafkaEventProducer
from ingestion.run_state import RunState


def build_runner(config):
    http_client = HttpClient(
        config.get("ingestion.user_agent"),
        config.get("ingestion.request_timeout_seconds"),
        config.get("ingestion.crawl_delay_seconds"),
        config.get("ingestion.max_retries"),
        config.get("ingestion.backoff_factor"),
    )
    ingestor = JoobleIngestor(
        http_client,
        config.get("ingestion.jooble.base_url"),
        config.get("ingestion.jooble.api_key"),
        config.get("ingestion.jooble.keywords"),
        config.get("ingestion.jooble.location"),
        config.get("ingestion.jooble.page_size"),
        config.get("ingestion.jooble.max_pages"),
    )
    producer = KafkaEventProducer(
        config.get("kafka.bootstrap_servers"),
        config.get("kafka.topic.jobs_raw"),
        config.get("kafka.producer.acks"),
        config.get("kafka.producer.retries"),
        config.get("kafka.producer.linger_ms"),
    )
    producer.ensure_topic(
        config.get("kafka.topic.partitions"),
        config.get("kafka.topic.replication_factor"),
        config.get("kafka.topic.retention_ms"),
    )
    event_builder = EventBuilder(config.get("ingestion.schema_version"))
    return IngestionRunner(
        ingestor,
        event_builder,
        producer,
        config.get("ingestion.poll_interval_seconds"),
        config.get("ingestion.run_log_path"),
        RunState(config.get("ingestion.state_directory"), ingestor.source_name),
    )


def raise_interrupt(signal_number, frame):
    raise KeyboardInterrupt


def main():
    signal.signal(signal.SIGTERM, raise_interrupt)
    config = IngestionConfig(env_file_path=".env")
    runner = build_runner(config)
    print(f"ingestion started, polling every {config.get('ingestion.poll_interval_seconds')}s")
    try:
        runner.run_forever()
    except KeyboardInterrupt:
        print(f"stopped after {runner.distinct_identifier_count} distinct postings")


if __name__ == "__main__":
    main()
