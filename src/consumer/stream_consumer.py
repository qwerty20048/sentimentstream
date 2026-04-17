"""
SentimentStream — Kafka Consumer
Reads posts from Kafka, classifies sentiment with DistilBERT,
and writes enriched docs to MongoDB.

Usage:
    python -m src.consumer.stream_consumer
"""

import os
import json
import logging
from datetime import datetime, timezone

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from src.classifier.sentiment import classify
from src.storage.mongo import save_post

logging.basicConfig(level=logging.INFO, format="%(asctime)s [CONSUMER] %(message)s")
log = logging.getLogger(__name__)

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC   = os.getenv("KAFKA_TOPIC",             "reddit-posts")
KAFKA_GROUP   = os.getenv("KAFKA_GROUP_ID",          "sentiment-consumers")


def process(raw: dict) -> dict:
    text = raw.get("title", "") + " " + raw.get("selftext", "")
    sentiment = classify(text.strip())
    return {**raw, "sentiment": sentiment, "processed_at": datetime.now(timezone.utc).isoformat()}


def run():
    log.info("Connecting to Kafka at %s ...", KAFKA_SERVERS)
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers    = KAFKA_SERVERS,
            group_id             = KAFKA_GROUP,
            auto_offset_reset    = "earliest",
            enable_auto_commit   = True,
            value_deserializer   = lambda v: json.loads(v.decode("utf-8")),
            consumer_timeout_ms  = -1,   # block forever
        )
    except NoBrokersAvailable:
        log.error("Kafka broker not available. Is Kafka running?")
        raise

    log.info("Listening on topic '%s' (group: %s)", KAFKA_TOPIC, KAFKA_GROUP)
    processed = 0

    try:
        for msg in consumer:
            raw = msg.value
            try:
                enriched = process(raw)
                doc_id   = save_post(enriched)
                label    = enriched["sentiment"]["label"]
                compound = enriched["sentiment"]["compound"]
                log.info("[%s] [%s %+.3f] %s", enriched["subreddit"], label, compound, enriched["title"][:60])
                processed += 1
            except Exception as e:
                log.error("Failed to process post %s: %s", raw.get("id"), e)
    except KeyboardInterrupt:
        log.info("Consumer stopped. Processed %d posts.", processed)
    finally:
        consumer.close()


if __name__ == "__main__":
    run()
