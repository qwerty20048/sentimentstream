"""
SentimentStream — MongoDB Storage Layer
Handles all reads/writes to MongoDB with a 30-day TTL index.
"""

import os
import logging
from datetime import datetime, timezone
from typing import Optional

from pymongo import MongoClient, ASCENDING, DESCENDING
from pymongo.collection import Collection

log = logging.getLogger(__name__)

MONGO_URI  = os.getenv("MONGO_URI",  "mongodb://localhost:27017")
MONGO_DB   = os.getenv("MONGO_DB",   "sentimentstream")
MONGO_COLL = os.getenv("MONGO_COLL", "posts")
TTL_DAYS   = int(os.getenv("TTL_DAYS", "30"))


def get_collection() -> Collection:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db     = client[MONGO_DB]
    coll   = db[MONGO_COLL]

    # TTL index: auto-delete docs older than TTL_DAYS
    coll.create_index(
        [("ingested_at", ASCENDING)],
        expireAfterSeconds=TTL_DAYS * 86400,
        background=True,
    )
    # query indexes
    coll.create_index([("subreddit", ASCENDING), ("created_utc", DESCENDING)], background=True)
    coll.create_index([("sentiment.label", ASCENDING)], background=True)

    return coll


def save_post(post: dict) -> str:
    """Insert a classified post. Returns inserted _id."""
    post["stored_at"] = datetime.now(timezone.utc)
    coll = get_collection()
    result = coll.update_one(
        {"id": post["id"]},
        {"$set": post},
        upsert=True,
    )
    return str(result.upserted_id or post["id"])


def recent_posts(
    subreddit: Optional[str] = None,
    label: Optional[str] = None,
    limit: int = 200,
) -> list[dict]:
    """Fetch recent classified posts with optional filters."""
    coll   = get_collection()
    query  = {}
    if subreddit and subreddit != "All":
        query["subreddit"] = subreddit
    if label and label != "All":
        query["sentiment.label"] = label

    cursor = coll.find(query, {"_id": 0}).sort("created_utc", DESCENDING).limit(limit)
    return list(cursor)


def sentiment_over_time(subreddit: Optional[str] = None) -> list[dict]:
    """Aggregate average compound sentiment by hour."""
    coll  = get_collection()
    match = {"$match": {"subreddit": subreddit}} if subreddit and subreddit != "All" else {"$match": {}}
    pipeline = [
        match,
        {"$addFields": {
            "hour": {"$dateToString": {"format": "%Y-%m-%dT%H:00", "date": "$stored_at"}}
        }},
        {"$group": {
            "_id":            "$hour",
            "avg_compound":   {"$avg": "$sentiment.compound"},
            "count":          {"$sum": 1},
            "positive_count": {"$sum": {"$cond": [{"$eq": ["$sentiment.label", "POSITIVE"]}, 1, 0]}},
            "negative_count": {"$sum": {"$cond": [{"$eq": ["$sentiment.label", "NEGATIVE"]}, 1, 0]}},
        }},
        {"$sort": {"_id": 1}},
    ]
    return list(coll.aggregate(pipeline))


def subreddit_summary() -> list[dict]:
    """Per-subreddit sentiment summary."""
    coll = get_collection()
    pipeline = [
        {"$group": {
            "_id":          "$subreddit",
            "total":        {"$sum": 1},
            "avg_compound": {"$avg": "$sentiment.compound"},
            "positive":     {"$sum": {"$cond": [{"$eq": ["$sentiment.label", "POSITIVE"]}, 1, 0]}},
            "negative":     {"$sum": {"$cond": [{"$eq": ["$sentiment.label", "NEGATIVE"]}, 1, 0]}},
        }},
        {"$sort": {"total": -1}},
    ]
    return list(coll.aggregate(pipeline))
