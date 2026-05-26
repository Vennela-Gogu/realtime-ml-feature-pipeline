import json
import time
from datetime import datetime

import pandas as pd
import streamlit as st
from confluent_kafka import Consumer
from streamlit_autorefresh import st_autorefresh

# -----------------------------
# Streamlit Page Config
# -----------------------------
st.set_page_config(
    page_title="Real-Time ML Feature Dashboard",
    layout="wide"
)

st.title("🚀 Real-Time ML Feature Pipeline Dashboard")

# Auto refresh every 3 sec
st_autorefresh(interval=3000, key="refresh")

# -----------------------------
# Kafka Consumer Config
# -----------------------------
consumer = Consumer({
    'bootstrap.servers': 'kafka:9092',
    'group.id': 'dashboard-group',
    'auto.offset.reset': 'latest'
})

consumer.subscribe(['feature-store'])

# -----------------------------
# Session State Storage
# -----------------------------
if 'feature_store' not in st.session_state:
    st.session_state.feature_store = {}

# -----------------------------
# Consume Kafka Messages
# -----------------------------
msg = consumer.poll(1.0)

while msg is not None:

    if not msg.error():

        try:
            data = json.loads(msg.value().decode('utf-8'))

            entity_id = str(data.get("user_id", "unknown"))

            data["last_updated"] = datetime.utcnow()

            st.session_state.feature_store[entity_id] = data

        except Exception as e:
            st.error(f"Error parsing message: {e}")

    msg = consumer.poll(0.1)

# -----------------------------
# Feature Freshness
# -----------------------------
st.subheader("📡 Feature Freshness")

freshness_data = []

for entity_id, features in st.session_state.feature_store.items():

    last_updated = features["last_updated"]

    freshness_seconds = (
        datetime.utcnow() - last_updated
    ).total_seconds()

    freshness_data.append({
        "entity_id": entity_id,
        "freshness_seconds": round(freshness_seconds, 2)
    })

if freshness_data:
    freshness_df = pd.DataFrame(freshness_data)
    st.dataframe(freshness_df, use_container_width=True)
else:
    st.info("No feature updates yet.")

# -----------------------------
# Entity Viewer
# -----------------------------
st.subheader("🔍 Entity Viewer")

search_id = st.text_input(
    "Enter user_id"
)

if search_id:

    if search_id in st.session_state.feature_store:

        st.json(
            st.session_state.feature_store[search_id]
        )

    else:
        st.warning("Entity not found.")

# -----------------------------
# Real-Time Features Table
# -----------------------------
st.subheader("📊 Latest Features")

if st.session_state.feature_store:

    latest_df = pd.DataFrame(
        list(st.session_state.feature_store.values())
    )

    st.dataframe(
        latest_df,
        use_container_width=True
    )

# -----------------------------
# Watermark / Late Events
# -----------------------------
st.subheader("⏱️ Watermark & Late Events")

watermark_data = {
    "current_watermark": datetime.utcnow().strftime("%H:%M:%S"),
    "late_events_dropped": 0
}

st.json(watermark_data)