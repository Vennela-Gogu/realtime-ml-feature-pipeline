import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092"
)

USER_EVENTS_TOPIC = os.getenv(
    "USER_EVENTS_TOPIC",
    "user_events"
)

CONTENT_METADATA_TOPIC = os.getenv(
    "CONTENT_METADATA_TOPIC",
    "content_metadata"
)

FEATURE_STORE_TOPIC = os.getenv(
    "FEATURE_STORE_TOPIC",
    "feature-store"
)

EVENT_TYPES = [
    "click",
    "view",
    "like",
    "share"
]

CONTENT_CATEGORIES = [
    "Sci-Fi",
    "Comedy",
    "Drama",
    "Sports",
    "Education",
    "Technology"
]