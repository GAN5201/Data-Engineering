# Author: Yau Kai Xuan

import signal
import sys
from pathlib import Path

from config.ingestion_config import IngestionConfig
from streaming.streaming_consumer import StreamingConsumer


def raise_interrupt(signal_number, frame):
    raise KeyboardInterrupt


def main():
    signal.signal(signal.SIGTERM, raise_interrupt)
    config = IngestionConfig(env_file_path=".env")

    consumer = StreamingConsumer(config)
    print("Starting Spark Structured Streaming Consumer...")
    try:
        consumer.start_pipeline()
    except KeyboardInterrupt:
        print("Spark Structured Streaming Consumer stopped.")


if __name__ == "__main__":
    main()
