import json
import random
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

from shared.constants import (
    KAFKA_BOOTSTRAP_SERVERS,
    USER_EVENTS_TOPIC,
    CONTENT_METADATA_TOPIC,
    EVENT_TYPES,
    CONTENT_CATEGORIES
)

from shared.schemas import (
    UserEvent,
    ContentMetadata
)

# -----------------------------
# CONFIG
# -----------------------------

SIMULATION_SPEED = 60
LATE_EVENT_PROBABILITY = 0.05

USERS = [
    "user_1",
    "user_2",
    "user_3",
    "user_4",
    "user_5"
]

CONTENT_IDS = [
    "content_1",
    "content_2",
    "content_3",
    "content_4",
    "content_5",
    "content_6"
]

USER_ARCHETYPES = {
    "binge_watcher": {
        "click_weight": 0.4,
        "view_weight": 0.3,
        "like_weight": 0.2,
        "share_weight": 0.1,
        "dwell_min": 15000,
        "dwell_max": 120000
    },
    "news_scanner": {
        "click_weight": 0.2,
        "view_weight": 0.6,
        "like_weight": 0.1,
        "share_weight": 0.1,
        "dwell_min": 1000,
        "dwell_max": 10000
    }
}

USER_BEHAVIOR = {
    "user_1": "binge_watcher",
    "user_2": "binge_watcher",
    "user_3": "news_scanner",
    "user_4": "news_scanner",
    "user_5": "binge_watcher"
}

# -----------------------------
# KAFKA PRODUCER
# -----------------------------

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8") if k else None
)

# -----------------------------
# METADATA GENERATION
# -----------------------------


def generate_metadata():
    metadata_records = []

    for content_id in CONTENT_IDS:
        metadata = ContentMetadata(
            category=random.choice(CONTENT_CATEGORIES),
            content_id=content_id,
            creator_id=f"creator_{random.randint(1,5)}",
            publish_timestamp=datetime.now(
                timezone.utc
            ).isoformat()
        )

        metadata_records.append(metadata)

    return metadata_records


def publish_metadata():
    print("Publishing content metadata...")

    metadata_records = generate_metadata()

    for record in metadata_records:
        producer.send(
            CONTENT_METADATA_TOPIC,
            key=record.content_id,
            value=record.to_dict()
        )

    producer.flush()

    print("Content metadata published.")


# -----------------------------
# EVENT GENERATION
# -----------------------------


def generate_event(user_id, simulated_time):

    archetype_name = USER_BEHAVIOR[user_id]
    archetype = USER_ARCHETYPES[archetype_name]

    event_type = random.choices(
        EVENT_TYPES,
        weights=[
            archetype["click_weight"],
            archetype["view_weight"],
            archetype["like_weight"],
            archetype["share_weight"]
        ]
    )[0]

    dwell_time = random.randint(
        archetype["dwell_min"],
        archetype["dwell_max"]
    )

    event_time = simulated_time

    # -----------------------------
    # LATE EVENT LOGIC
    # EXACTLY REQUIRED:
    # 35–90 seconds behind
    # -----------------------------

    if random.random() < LATE_EVENT_PROBABILITY:

        late_seconds = random.randint(35, 90)

        event_time = simulated_time - timedelta(
            seconds=late_seconds
        )

        print(
            f"LATE EVENT GENERATED "
            f"({late_seconds}s late)"
        )

    event = UserEvent(
        user_id=user_id,
        content_id=random.choice(CONTENT_IDS),
        event_type=event_type,
        dwell_time_ms=dwell_time,
        timestamp=event_time.isoformat()
    )

    return event


def produce_events():

    print("Starting user event simulation...")

    simulated_time = datetime.now(timezone.utc)

    while True:

        for user_id in USERS:

            event = generate_event(
                user_id,
                simulated_time
            )

            producer.send(
                USER_EVENTS_TOPIC,
                key=event.user_id,
                value=event.to_dict()
            )

            print(
                f"Produced: {event.to_dict()}"
            )

        producer.flush()

        # --------------------------------
        # ACCELERATED TIME
        # 1 second real = 1 minute sim
        # --------------------------------

        simulated_time += timedelta(
            seconds=SIMULATION_SPEED
        )

        time.sleep(1)


# -----------------------------
# MAIN
# -----------------------------

if __name__ == "__main__":

    time.sleep(20)

    publish_metadata()

    produce_events()