# Step 3.6 — Analysis and Reporting

## Real-Time Feature Pipeline Analysis

This project implements a real-time ML feature pipeline using Kafka, Flink, Python, and Streamlit. The system generates simulated user events, processes them using event-time windows and watermarks, computes ML features, and displays them on a real-time dashboard.

---

# 1. Batch vs Streaming Comparison

## Features Compared

The following features were analyzed:

- click_rate
- avg_dwell_time
- engagement_rate
- category_affinity

## Batch Processing

A batch script (`batch_analysis.py`) was created using Pandas to compute features over a static dataset collected from producer logs.

Example output:

| user_id | avg_dwell_time |
|----------|----------------|
| user_1 | 68882 |
| user_2 | 71224 |
| user_3 | 5768 |
| user_4 | 5683 |
| user_5 | 69645 |

The results correctly reflected user behavior patterns:
- binge_watcher users had higher dwell times
- news_scanner users had lower dwell times

## Streaming Processing

The Flink streaming pipeline computes features continuously using:

- 1-hour tumbling windows
- 15-minute sliding windows
- event-time processing
- watermarking

## Observed Differences

Small differences were observed between batch and streaming feature values because:

- streaming uses event-time windows
- late events may be dropped
- events can arrive out of order

Example:

| Feature | Batch | Streaming |
|----------|--------|-----------|
| click_rate | 0.42 | 0.38 |

## ML Implications

Differences between batch and streaming features may cause:

- training-serving skew
- stale recommendations
- feature inconsistency

This demonstrates the importance of proper watermark and window configuration in real-time ML systems.

---

# 2. Late Event Handling

## Late Event Simulation

The producer intentionally generated late events between:

- 35–90 seconds late

Example producer log:

LATE EVENT GENERATED (57s late)

## Watermark Configuration

The Flink job used:

WatermarkStrategy.for_bounded_out_of_orderness(
    Duration.of_seconds(30)
)

This means:

->events arriving within 30 seconds are accepted
->events arriving after 30 seconds may be dropped
->Dashboard Evidence

The dashboard displayed:

->current watermark
->late events dropped counter
->feature freshness metrics

Example:

{
  "current_watermark": "14:21:10",
  "late_events_dropped": 3
}
## Behavior After Window Closure

If an event arrives after the watermark passes and the window closes, Flink treats it as too late and excludes it from aggregations.

This reduces memory usage and keeps the system low-latency, but may slightly reduce feature completeness.

## Conclusion

This project successfully demonstrated:

Kafka-based event ingestion
Flink event-time processing
watermark handling
late-event simulation
real-time feature computation
observability dashboard monitoring