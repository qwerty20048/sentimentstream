"""
SentimentStream — Reddit Producer
Streams posts from configured subreddits into a Kafka topic.

Usage:
    python -m src.producer.reddit_producer

Requires env vars (or .env):
    REDDIT_CLIENT_ID, REDDIT_CLIENT_SECRET, REDDIT_USER_AGENT
    KAFKA_BOOTSTRAP_SERVERS  (default: localhost:9092)
    KAFKA_TOPIC              (default: reddit-posts)
    SUBREDDITS               (comma-separated, default: technology,worldnews,science)
"""

import os
import json
import time
import logging
from datetime import datetime

import praw
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [PRODUCER] %(message)s")
log = logging.getLogger(__name__)

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC   = os.getenv("KAFKA_TOPIC", "reddit-posts")
SUBREDDITS    = os.getenv("SUBREDDITS", "technology,worldnews,science,programming,datascience").split(",")
RATE_LIMIT    = float(os.getenv("RATE_LIMIT_SECONDS", "0.5"))  # seconds between posts


def build_reddit() -> praw.Reddit:
    return praw.Reddit(
        client_id     = os.environ["REDDIT_CLIENT_ID"],
        client_secret = os.environ["REDDIT_CLIENT_SECRET"],
        user_agent    = os.getenv("REDDIT_USER_AGENT", "SentimentStream/1.0"),
    )


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers = KAFKA_SERVERS,
        value_serializer  = lambda v: json.dumps(v).encode("utf-8"),
        key_serializer    = lambda k: k.encode("utf-8"),
        acks              = "all",
        retries           = 3,
    )


def stream(reddit: praw.Reddit, producer: KafkaProducer):
    subreddit = reddit.subreddit("+".join(SUBREDDITS))
    log.info("Streaming from r/%s → topic '%s'", "+".join(SUBREDDITS), KAFKA_TOPIC)

    for submission in subreddit.stream.submissions(skip_existing=True):
        payload = {
            "id":         submission.id,
            "subreddit":  submission.subreddit.display_name,
            "title":      submission.title,
            "selftext":   submission.selftext[:500] if submission.selftext else "",
            "score":      submission.score,
            "url":        submission.url,
            "author":     str(submission.author),
            "created_utc": submission.created_utc,
            "ingested_at": datetime.utcnow().isoformat(),
        }
        producer.send(KAFKA_TOPIC, key=submission.id, value=payload)
        log.info("Sent post [r/%s] %s", payload["subreddit"], payload["title"][:60])
        time.sleep(RATE_LIMIT)


def main():
    reddit   = build_reddit()
    producer = build_producer()
    try:
        stream(reddit, producer)
    except KeyboardInterrupt:
        log.info("Producer stopped.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
