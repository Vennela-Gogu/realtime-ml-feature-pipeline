import json
import os
from datetime import datetime

from pyflink.common import Types, WatermarkStrategy, Time
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Duration

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import ProcessWindowFunction

from pyflink.datastream.window import (
    TumblingEventTimeWindows,
    SlidingEventTimeWindows
)

from pyflink.datastream.connectors import (
    FlinkKafkaConsumer,
    FlinkKafkaProducer
)
from pyflink.common.watermark_strategy import TimestampAssigner

# ---------------------------------------------------------
# Config
# ---------------------------------------------------------

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092"
)

USER_EVENTS_TOPIC = "user-events"
FEATURE_STORE_TOPIC = "feature-store"

from pyflink.datastream import StreamExecutionEnvironment

env = StreamExecutionEnvironment.get_execution_environment()

env.add_jars(
    "file:///opt/flink/lib/flink-sql-connector-kafka-3.0.2-1.18.jar"
)



# ---------------------------------------------------------
# Flink Environment
# ---------------------------------------------------------

env = StreamExecutionEnvironment.get_execution_environment()

env.set_parallelism(1)

env.enable_checkpointing(10000)

# ---------------------------------------------------------
# Kafka Source
# ---------------------------------------------------------

consumer = FlinkKafkaConsumer(
    topics=USER_EVENTS_TOPIC,
    deserialization_schema=SimpleStringSchema(),
    properties={
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": "feature-group"
    }
)

stream = env.add_source(consumer)

# ---------------------------------------------------------
# Watermark Strategy
# ---------------------------------------------------------

class EventTimestampAssigner(TimestampAssigner):

    def extract_timestamp(self, value, record_timestamp):

        event = json.loads(value)

        return int(
            datetime.fromisoformat(
                event["timestamp"].replace("Z", "+00:00")
            ).timestamp() * 1000
        )


watermark_strategy = (
    WatermarkStrategy
    .for_bounded_out_of_orderness(
        Duration.of_seconds(30)
    )
    .with_timestamp_assigner(
        EventTimestampAssigner()
    )
)

stream = stream.assign_timestamps_and_watermarks(
    watermark_strategy
)

# ---------------------------------------------------------
# Parse Stream
# ---------------------------------------------------------

parsed_stream = stream.map(
    lambda x: json.loads(x)
)

# ---------------------------------------------------------
# USER FEATURE AGGREGATION
# ---------------------------------------------------------

def user_window_aggregate(events):

    total_events = len(events)

    click_events = sum(
        1 for e in events
        if e["event_type"] == "click"
    )

    total_dwell = sum(
        int(e["dwell_time_ms"])
        for e in events
    )

    avg_dwell = (
        total_dwell / total_events
        if total_events > 0 else 0
    )

    click_rate = (
        click_events / total_events
        if total_events > 0 else 0
    )

    user_id = events[0]["user_id"]

    now = datetime.utcnow().isoformat()

    return [
        {
            "entity_id": user_id,
            "feature_name": "click_rate",
            "feature_value": click_rate,
            "computed_at": now
        },
        {
            "entity_id": user_id,
            "feature_name": "avg_dwell_time",
            "feature_value": avg_dwell,
            "computed_at": now
        }
    ]


class UserFeatureProcessFunction(ProcessWindowFunction):

    def process(self, key, context, elements):

        events = list(elements)

        for item in user_window_aggregate(events):
            yield json.dumps(item)


user_features = (
    parsed_stream
    .key_by(lambda e: e["user_id"])
    .window(
        TumblingEventTimeWindows.of(
            Time.hours(1)
        )
    )
    .process(
        UserFeatureProcessFunction(),
        output_type=Types.STRING()
    )
)

# ---------------------------------------------------------
# CONTENT FEATURE AGGREGATION
# ---------------------------------------------------------

def content_window_aggregate(events):

    views = sum(
        1 for e in events
        if e["event_type"] == "view"
    )

    engagement = sum(
        1 for e in events
        if e["event_type"] in ["like", "share"]
    )

    engagement_rate = (
        engagement / views
        if views > 0 else 0
    )

    content_id = events[0]["content_id"]

    now = datetime.utcnow().isoformat()

    return {
        "entity_id": content_id,
        "feature_name": "engagement_rate",
        "feature_value": engagement_rate,
        "computed_at": now
    }


class ContentFeatureProcessFunction(ProcessWindowFunction):

    def process(self, key, context, elements):

        events = list(elements)

        yield json.dumps(
            content_window_aggregate(events)
        )


content_features = (
    parsed_stream
    .key_by(lambda e: e["content_id"])
    .window(
        SlidingEventTimeWindows.of(
            Time.minutes(15),
            Time.minutes(5)
        )
    )
    .process(
        ContentFeatureProcessFunction(),
        output_type=Types.STRING()
    )
)

# ---------------------------------------------------------
# CATEGORY AFFINITY
# ---------------------------------------------------------

CONTENT_CATEGORIES = {
    "content_1": "sports",
    "content_2": "movies",
    "content_3": "news",
    "content_4": "music",
    "content_5": "gaming",
    "content_6": "science"
}


def category_affinity(events):

    category_counts = {}

    for e in events:

        category = CONTENT_CATEGORIES.get(
            e["content_id"],
            "unknown"
        )

        category_counts[category] = (
            category_counts.get(category, 0) + 1
        )

    user_id = events[0]["user_id"]

    now = datetime.utcnow().isoformat()

    results = []

    for category, score in category_counts.items():

        results.append({
            "entity_id": user_id,
            "feature_name": f"category_affinity_{category}",
            "feature_value": score,
            "computed_at": now
        })

    return results


class AffinityProcessFunction(ProcessWindowFunction):

    def process(self, key, context, elements):

        events = list(elements)

        for item in category_affinity(events):
            yield json.dumps(item)


affinity_features = (
    parsed_stream
    .key_by(lambda e: e["user_id"])
    .window(
        TumblingEventTimeWindows.of(
            Time.hours(1)
        )
    )
    .process(
        AffinityProcessFunction(),
        output_type=Types.STRING()
    )
)

# ---------------------------------------------------------
# Union All Streams
# ---------------------------------------------------------

all_features = user_features.union(
    content_features,
    affinity_features
)

# ---------------------------------------------------------
# Kafka Sink
# ---------------------------------------------------------

producer = FlinkKafkaProducer(
    topic=FEATURE_STORE_TOPIC,
    serialization_schema=SimpleStringSchema(),
    producer_config={
        "bootstrap.servers": BOOTSTRAP_SERVERS
    }
)

all_features.add_sink(producer)

# ---------------------------------------------------------
# Execute Pipeline
# ---------------------------------------------------------

env.execute("real-time-feature-pipeline")