"""
SentimentStream — Streamlit Dashboard
Live sentiment tracking across subreddits.

Run: streamlit run src/dashboard/app.py
"""

import time
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

#  page config 
st.set_page_config(
    page_title="SentimentStream",
    page_icon="",
    layout="wide",
    initial_sidebar_state="expanded",
)

#  custom CSS 
st.markdown("""
<style>
    .block-container { padding-top: 1.5rem; }
    .metric-label { font-size: 0.8rem; color: #94a3b8; }
    .stMetric > div { background: #1e293b; border-radius: 12px; padding: 1rem; }
</style>
""", unsafe_allow_html=True)

#  import storage (graceful fallback if MongoDB not running) 
try:
    from src.storage.mongo import recent_posts, sentiment_over_time, subreddit_summary
    MONGO_OK = True
except Exception:
    MONGO_OK = False


def mock_data(n=150):
    """Fallback synthetic data when MongoDB is offline."""
    import numpy as np
    import random
    from datetime import datetime, timedelta

    rng        = np.random.default_rng(42)
    subreddits = ["technology", "worldnews", "science", "programming", "datascience"]
    labels     = rng.choice(["POSITIVE", "NEGATIVE"], size=n, p=[0.55, 0.45])
    compounds  = [rng.uniform(0.5, 0.99) if l == "POSITIVE" else rng.uniform(-0.99, -0.5) for l in labels]
    now        = datetime.utcnow()

    titles = [
        "Researchers develop breakthrough battery technology",
        "Study finds remote work improves productivity significantly",
        "Tech layoffs continue as market conditions worsen",
        "New AI model surpasses human performance on benchmarks",
        "Climate scientists warn of accelerating ice melt",
        "Open source project reaches 100k GitHub stars",
        "Crypto market crashes again amid regulation fears",
        "Scientists discover new species in Amazon rainforest",
    ]

    return [
        {
            "id":        f"mock_{i}",
            "subreddit": random.choice(subreddits),
            "title":     random.choice(titles),
            "score":     int(rng.integers(0, 50000)),
            "created_utc": (now - timedelta(minutes=i * 2)).timestamp(),
            "sentiment": {
                "label":    labels[i],
                "score":    abs(compounds[i]),
                "compound": compounds[i],
            },
        }
        for i in range(n)
    ]


#  sidebar 
with st.sidebar:
    st.title(" SentimentStream")
    st.caption("Real-time Reddit sentiment via DistilBERT + Kafka")
    st.divider()

    SUBREDDITS = ["All", "technology", "worldnews", "science", "programming", "datascience", "MachineLearning"]
    sub_filter   = st.selectbox("Subreddit", SUBREDDITS)
    label_filter = st.selectbox("Sentiment", ["All", "POSITIVE", "NEGATIVE"])
    limit        = st.slider("Posts to load", 50, 500, 200, step=50)
    auto_refresh = st.toggle("Auto-refresh (30s)", value=False)
    st.divider()

    if not MONGO_OK:
        st.warning("MongoDB offline — showing mock data")
    else:
        st.success("MongoDB connected")

#  load data 
if MONGO_OK:
    posts      = recent_posts(sub_filter if sub_filter != "All" else None,
                               label_filter if label_filter != "All" else None,
                               limit=limit)
    time_data  = sentiment_over_time(sub_filter if sub_filter != "All" else None)
    sub_data   = subreddit_summary()
else:
    posts      = mock_data(limit)
    time_data  = []
    sub_data   = []

df = pd.DataFrame(posts)
if df.empty:
    st.warning("No posts found. Start the producer and consumer, or check your filters.")
    st.stop()

# flatten sentiment column
if "sentiment" in df.columns:
    df["label"]    = df["sentiment"].apply(lambda x: x.get("label",    "NEUTRAL") if isinstance(x, dict) else "NEUTRAL")
    df["compound"] = df["sentiment"].apply(lambda x: x.get("compound", 0.0)       if isinstance(x, dict) else 0.0)
    df["score"]    = df["sentiment"].apply(lambda x: x.get("score",    0.0)       if isinstance(x, dict) else 0.0)

#  KPIs 
total     = len(df)
positive  = (df["label"] == "POSITIVE").sum()
negative  = (df["label"] == "NEGATIVE").sum()
avg_comp  = df["compound"].mean()

k1, k2, k3, k4 = st.columns(4)
k1.metric("Total Posts",     f"{total:,}")
k2.metric("Positive",        f"{positive:,}",  f"{positive/total:.0%}")
k3.metric("Negative",        f"{negative:,}",  f"-{negative/total:.0%}")
k4.metric("Avg Sentiment",   f"{avg_comp:+.3f}", "compound score")

st.divider()

#  charts 
col1, col2 = st.columns([3, 2])

with col1:
    st.subheader("Sentiment Over Time")
    if time_data:
        tdf = pd.DataFrame(time_data).rename(columns={"_id": "hour"})
        fig = px.line(tdf, x="hour", y="avg_compound",
                      color_discrete_sequence=["#3b82f6"],
                      labels={"hour": "Hour", "avg_compound": "Avg Compound"})
        fig.add_hline(y=0, line_dash="dash", line_color="#94a3b8", opacity=0.5)
        fig.update_layout(paper_bgcolor="#0f172a", plot_bgcolor="#0f172a",
                          font_color="#e2e8f0", margin=dict(l=20, r=20, t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)
    else:
        # fallback: compound distribution
        fig = px.histogram(df, x="compound", color="label",
                           color_discrete_map={"POSITIVE": "#22c55e", "NEGATIVE": "#ef4444"},
                           nbins=30, title="Compound Score Distribution",
                           labels={"compound": "Compound Score"})
        fig.update_layout(paper_bgcolor="#0f172a", plot_bgcolor="#0f172a",
                          font_color="#e2e8f0", margin=dict(l=20, r=20, t=30, b=20))
        st.plotly_chart(fig, use_container_width=True)

with col2:
    st.subheader("By Subreddit")
    if sub_data:
        sdf = pd.DataFrame(sub_data).rename(columns={"_id": "subreddit"})
        fig = px.bar(sdf, x="avg_compound", y="subreddit", orientation="h",
                     color="avg_compound", color_continuous_scale="RdYlGn",
                     labels={"avg_compound": "Avg Sentiment", "subreddit": ""},
                     range_color=[-1, 1])
        fig.update_layout(paper_bgcolor="#0f172a", plot_bgcolor="#0f172a",
                          font_color="#e2e8f0", coloraxis_showscale=False,
                          margin=dict(l=20, r=20, t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)
    else:
        sub_counts = df.groupby(["subreddit", "label"]).size().reset_index(name="count")
        fig = px.bar(sub_counts, x="subreddit", y="count", color="label",
                     color_discrete_map={"POSITIVE": "#22c55e", "NEGATIVE": "#ef4444"},
                     barmode="stack")
        fig.update_layout(paper_bgcolor="#0f172a", plot_bgcolor="#0f172a",
                          font_color="#e2e8f0", margin=dict(l=20, r=20, t=20, b=20))
        st.plotly_chart(fig, use_container_width=True)

#  live feed 
st.subheader("Live Post Feed")

COLOUR = {"POSITIVE": "", "NEGATIVE": "", "NEUTRAL": ""}

for _, row in df.head(50).iterrows():
    label    = row.get("label", "NEUTRAL")
    compound = row.get("compound", 0.0)
    icon     = COLOUR.get(label, "")
    sub      = row.get("subreddit", "?")
    title    = row.get("title", "")
    score    = row.get("score", 0)

    with st.container():
        c1, c2 = st.columns([5, 1])
        c1.markdown(f"{icon} **r/{sub}** — {title[:100]}")
        c2.markdown(f"`{compound:+.3f}`")

#  auto-refresh 
if auto_refresh:
    time.sleep(30)
    st.rerun()
