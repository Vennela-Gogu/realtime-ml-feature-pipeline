# Real-Time ML Feature Pipeline

A production-style real-time machine learning feature pipeline built using Apache Kafka, Apache Flink, Python, Docker, and Streamlit.

The project simulates real-time user activity, processes streaming events with event-time semantics and watermarking, computes ML-ready features, and visualizes the pipeline through a real-time observability dashboard.

---

# Architecture

Pipeline Flow:

Producer → Kafka → Flink → Kafka Feature Store → Streamlit Dashboard

Components:

- Apache Kafka for event streaming
- Apache Flink for stream processing
- Python Producer for simulated user events
- Streamlit Dashboard for observability
- Docker Compose for orchestration

---

# Features

## Real-Time Event Streaming
- Simulates user interactions:
  - click
  - view
  - like
  - share
- Accelerated event-time simulation
- Multiple user behavior archetypes

## Stream Processing with Flink
- Event-time processing
- Watermark handling
- Late-event simulation
- Tumbling windows
- Sliding windows
- Real-time feature computation

## Computed Features
- click_rate
- avg_dwell_time
- engagement_rate
- category_affinity

## Observability Dashboard
- Real-time feature updates
- Feature freshness tracking
- Entity viewer
- Watermark monitoring
- Late-event monitoring

## Analysis & Reporting
- Batch vs streaming comparison
- Late-event handling analysis
- Watermark behavior documentation

---

# Project Structure

```text
realtime-ml-feature-pipeline/
│
├── dashboard/
│   ├── app.py
│   └── Dockerfile
│
├── flink-job/
│   └── job.py
│
├── producer/
│   ├── app.py
│   └── Dockerfile
│
├── scripts/
│   └── create-topics.sh
│
├── shared/
│   ├── constants.py
│   └── schemas.py
│
├── docker-compose.yml
├── requirements.txt
├── batch_analysis.py
├── ANALYSIS.md
├── README.md
├── .env.example
└── submission.json

## Technologies Used

Python 3.11
Apache Kafka
Apache Flink
Streamlit
Docker
Docker Compose
Pandas

Prerequisites
Install:

   Docker Desktop
   VS Code (recommended)

Verify installation:

   docker --version
   docker compose version
   Environment Variables

Create a .env file in the project root.

Example:
  KAFKA_BOOTSTRAP_SERVERS=kafka:9092

## Setup Instructions
1. Clone Repository
   git clone <your-repository-url>
   cd realtime-ml-feature-pipeline
2. Build and Start Services

Run:

docker compose up --build

This starts:
  Zookeeper
  Kafka
  Kafka topic initializer
  Flink JobManager
  Flink TaskManager
  Producer
  Dashboard

Access Services
Flink Dashboard
URL:
http://localhost:8081

Streamlit Dashboard
URL:
http://localhost:8501

Kafka Topics
The project automatically creates:
->user-events
->content-metadata
->feature-store

Running the Pipeline

After containers start:

1.Producer generates simulated events
2.Kafka streams events
3.Flink processes events
4.Features are pushed to feature-store
5.Dashboard displays real-time updates

## Verifying Producer Logs

View producer logs:

docker logs -f producer

Example:

Produced: {...}
LATE EVENT GENERATED (57s late)

## Running Batch Analysis

The project includes a batch-processing comparison script.

Run:

python batch_analysis.py

Example output:

===== BATCH FEATURE ANALYSIS =====

         avg_dwell_time
user_id
user_1     68882.21
user_2     71224.54
user_3      5768.46
user_4      5683.49
user_5     69645.37

## Watermark & Late Event Handling

The Flink pipeline uses:

WatermarkStrategy.for_bounded_out_of_orderness(
    Duration.of_seconds(30)
)

Behavior:
  Events within 30 seconds delay are accepted
  Events beyond 30 seconds may be dropped
The producer intentionally generates late events between:
  35–90 seconds late

## Dashboard Features

The Streamlit dashboard provides:

Real-time feature monitoring
Feature freshness metrics
Entity search
Watermark visualization
Late-event tracking
Analysis Report

Detailed analysis available in:

ANALYSIS.md

Includes:
     Batch vs streaming comparison
     Late-event behavior
     Watermark analysis
     ML system implications

## Docker Commands
Stop Containers
docker compose down
Restart Containers
docker compose up
Rebuild Containers
docker compose up --build

## Conclusion

This project demonstrates a complete real-time ML feature engineering pipeline using modern streaming technologies.

Key concepts implemented:

Event-time processing
Watermarks
Late-event handling
Real-time feature computation
Streaming observability
Batch vs streaming analysis

The system successfully simulates a production-style streaming ML architecture using Kafka and Flink.