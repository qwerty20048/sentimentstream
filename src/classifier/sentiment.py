"""
SentimentStream — Sentiment Classifier
Fine-tuned DistilBERT (distilbert-base-uncased-finetuned-sst-2-english)
wrapping HuggingFace pipeline for fast inference.
"""

import logging
from functools import lru_cache
from typing import Literal

log = logging.getLogger(__name__)

SentimentLabel = Literal["POSITIVE", "NEGATIVE", "NEUTRAL"]


@lru_cache(maxsize=1)
def _load_pipeline():
    from transformers import pipeline
    log.info("Loading DistilBERT sentiment model...")
    clf = pipeline(
        "sentiment-analysis",
        model="distilbert-base-uncased-finetuned-sst-2-english",
        truncation=True,
        max_length=512,
    )
    log.info("Model loaded.")
    return clf


def classify(text: str) -> dict:
    """
    Classify a piece of text.

    Returns:
        {
            "label":      "POSITIVE" | "NEGATIVE",
            "score":      float (confidence 0–1),
            "compound":   float (-1 to +1, positive = good)
        }
    """
    if not text or not text.strip():
        return {"label": "NEUTRAL", "score": 0.0, "compound": 0.0}

    clf    = _load_pipeline()
    result = clf(text[:512])[0]
    label  = result["label"]   # "POSITIVE" or "NEGATIVE"
    score  = result["score"]

    # compound: +score if positive, -score if negative
    compound = score if label == "POSITIVE" else -score

    return {"label": label, "score": round(score, 4), "compound": round(compound, 4)}


def classify_batch(texts: list[str]) -> list[dict]:
    """Batch classify a list of texts."""
    clf     = _load_pipeline()
    results = clf([t[:512] for t in texts], batch_size=16, truncation=True)
    output  = []
    for r in results:
        label    = r["label"]
        score    = r["score"]
        compound = score if label == "POSITIVE" else -score
        output.append({"label": label, "score": round(score, 4), "compound": round(compound, 4)})
    return output


if __name__ == "__main__":
    samples = [
        "This is absolutely incredible news for the tech industry!",
        "I'm devastated after getting rejected from my dream job.",
        "Scientists published a new study today.",
        "The new AI model is completely overhyped and underwhelming.",
    ]
    for text in samples:
        r = classify(text)
        print(f"[{r['label']:8s} {r['compound']:+.3f}] {text[:60]}")
