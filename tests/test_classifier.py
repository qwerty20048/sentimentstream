"""Tests for the SentimentStream classifier."""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src.classifier.sentiment import classify, classify_batch


def test_positive_sentiment():
    result = classify("This is absolutely amazing and wonderful news!")
    assert result["label"] == "POSITIVE"
    assert result["compound"] > 0


def test_negative_sentiment():
    result = classify("This is terrible, awful, and completely devastating.")
    assert result["label"] == "NEGATIVE"
    assert result["compound"] < 0


def test_empty_string():
    result = classify("")
    assert result["label"] == "NEUTRAL"
    assert result["compound"] == 0.0


def test_batch_classify():
    texts = [
        "Incredible breakthrough in renewable energy!",
        "Stock market crashes to historic lows.",
    ]
    results = classify_batch(texts)
    assert len(results) == 2
    assert results[0]["label"] == "POSITIVE"
    assert results[1]["label"] == "NEGATIVE"


def test_score_range():
    result = classify("Python is a great programming language.")
    assert 0.0 <= result["score"] <= 1.0
    assert -1.0 <= result["compound"] <= 1.0
