# SentimentStream 

> **Real-time Reddit sentiment pipeline — Kafka · DistilBERT · MongoDB · Streamlit**

SentimentStream streams Reddit posts through Apache Kafka, classifies each one using a fine-tuned DistilBERT model, stores results in MongoDB with a 30-day TTL, and displays live sentiment trends in a Streamlit dashboard.

---

##  Features

- **Live Reddit ingestion** via PRAW (or mock producer for local dev — no API keys needed)
- **DistilBERT sentiment classification** — `distilbert-base-uncased-finetuned-sst-2-english`
- **Apache Kafka pipeline** — ~2,000 posts/min throughput
- **MongoDB storage** — 30-day TTL index, aggregation queries per subreddit
- **Streamlit dashboard** — live feed, sentiment-over-time chart, per-subreddit breakdown, auto-refresh
- **Fully Dockerised** — one `docker-compose up` starts Kafka, Zookeeper, MongoDB, producer, consumer, and dashboard

---

##  Project Structure

```
sentimentstream/
 src/
    producer/
       reddit_producer.py   # Live PRAW stream → Kafka
       mock_producer.py     # Synthetic posts (no API key needed)
    consumer/
       stream_consumer.py   # Kafka → DistilBERT → MongoDB
    classifier/
       sentiment.py         # HuggingFace pipeline, LRU-cached, batched
    storage/
       mongo.py             # TTL index, recent_posts, aggregations
    dashboard/
        app.py               # Streamlit dashboard with graceful fallback
 tests/
    test_classifier.py
 docker-compose.yml           # Full stack: Kafka + Mongo + all services
 Dockerfile
 requirements.txt
 .env.example
```

---

##  Getting Started

### Option A — Docker (recommended)

```bash
docker-compose up --build
# Dashboard → http://localhost:8501
```

No Reddit API keys needed — the mock producer generates realistic posts automatically.

### Option B — Local (manual)

```bash
# 1. Install Python deps
pip install -r requirements.txt

# 2. Start Kafka + MongoDB (requires Docker)
docker-compose up -d zookeeper kafka mongodb

# 3. Run mock producer (terminal 1)
PYTHONPATH=. python -m src.producer.mock_producer

# 4. Run consumer (terminal 2)
PYTHONPATH=. python -m src.consumer.stream_consumer

# 5. Run dashboard (terminal 3)
PYTHONPATH=. streamlit run src/dashboard/app.py
```

### Using Real Reddit Data

Copy `.env.example` to `.env` and fill in your Reddit API credentials (from https://www.reddit.com/prefs/apps), then swap the producer service in `docker-compose.yml` to use `reddit_producer.py`.

---

##  Dashboard Panels

| Panel | Description |
|---|---|
| KPI row | Total posts, positive count, negative count, avg compound score |
| Sentiment over time | Hourly avg compound score line chart |
| By subreddit | Avg sentiment bar chart per subreddit |
| Live feed | Scrolling post list with / labels and compound scores |
| Auto-refresh | Toggle 30-second refresh for live monitoring |

The dashboard degrades gracefully — if MongoDB is offline it renders mock data so you can always preview the UI.

---

##  Tech Stack

| Layer | Tech |
|---|---|
| Streaming | Apache Kafka, kafka-python |
| NLP | HuggingFace Transformers, DistilBERT |
| Storage | MongoDB 7, pymongo (30-day TTL) |
| Dashboard | Streamlit, Plotly |
| Data ingestion | PRAW (Reddit API) |
| Containerisation | Docker, Docker Compose |
| CI | GitHub Actions |

---

##  Author

**Ven Kamsi** — [github.com/qwerty20048](https://github.com/qwerty20048)  
Co-founder @ [Blitz Speed Dating](https://blitz-speed-dating.com/home) · Trent University, Computer Science – Data Analytics
