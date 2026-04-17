"""
SentimentStream — Mock Producer
Generates synthetic Reddit posts and pushes them to Kafka.
Use this for local development without Reddit API credentials.

Usage:
    python -m src.producer.mock_producer
"""

import json
import time
import random
import logging
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s [MOCK-PRODUCER] %(message)s")
log = logging.getLogger(__name__)

KAFKA_SERVERS = "localhost:9092"
KAFKA_TOPIC   = "reddit-posts"

SUBREDDITS = ["technology", "worldnews", "science", "programming", "datascience", "MachineLearning"]

TEMPLATES = [
    "OpenAI just released a new model and it's {adj}",
    "Why {topic} is changing the world faster than we think",
    "I built a {thing} in Python and the results were {adj}",
    "Study shows that {topic} has {adj} effects on {subject}",
    "Breaking: {country} announces major {topic} initiative",
    "Hot take: {topic} is {adj} and here's why",
    "Just got rejected from {company} after 6 rounds. Feeling {emotion}",
    "Finally cracked the {topic} interview at {company} — AMA",
    "Why is {thing} so {adj}? Need help",
    "Meta analysis of 200 papers concludes {topic} is {adj}",
]

ADJS     = ["incredible", "terrible", "overrated", "groundbreaking", "disappointing", "revolutionary", "worrying", "surprising"]
TOPICS   = ["AI", "climate change", "remote work", "quantum computing", "crypto", "social media", "data privacy", "automation"]
SUBJECTS = ["productivity", "mental health", "the economy", "society", "younger generations"]
THINGS   = ["sentiment analyser", "web scraper", "REST API", "recommendation engine", "chatbot", "ETL pipeline"]
COMPANIES = ["Google", "Meta", "Amazon", "OpenAI", "Anthropic", "Netflix", "Spotify"]
COUNTRIES = ["Canada", "Germany", "Japan", "the UK", "Australia", "France"]
EMOTIONS  = ["crushed", "motivated", "confused", "relieved", "devastated"]


def random_post(i: int) -> dict:
    template = random.choice(TEMPLATES)
    title = template.format(
        adj=random.choice(ADJS),
        topic=random.choice(TOPICS),
        subject=random.choice(SUBJECTS),
        thing=random.choice(THINGS),
        company=random.choice(COMPANIES),
        country=random.choice(COUNTRIES),
        emotion=random.choice(EMOTIONS),
    )
    return {
        "id":          f"mock_{i:06d}",
        "subreddit":   random.choice(SUBREDDITS),
        "title":       title,
        "selftext":    "",
        "score":       random.randint(0, 50000),
        "url":         f"https://reddit.com/r/mock/comments/mock_{i}",
        "author":      f"user_{random.randint(1000,9999)}",
        "created_utc": datetime.now(timezone.utc).timestamp(),
        "ingested_at": datetime.utcnow().isoformat(),
    }


def main(n: int = 0, delay: float = 0.3):
    """
    n=0 → run forever
    n>0 → produce exactly n posts then stop
    """
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
        )
    except NoBrokersAvailable:
        log.warning("Kafka not available — writing mock posts to stdout instead.")
        producer = None

    i = 0
    try:
        while n == 0 or i < n:
            post = random_post(i)
            if producer:
                producer.send(KAFKA_TOPIC, key=post["id"], value=post)
                log.info("[r/%s] %s", post["subreddit"], post["title"][:70])
            else:
                print(json.dumps(post, indent=2))
            i += 1
            time.sleep(delay)
    except KeyboardInterrupt:
        log.info("Mock producer stopped after %d posts.", i)
    finally:
        if producer:
            producer.flush()
            producer.close()


if __name__ == "__main__":
    main()
