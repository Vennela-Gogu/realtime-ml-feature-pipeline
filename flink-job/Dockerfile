FROM python:3.10-slim

WORKDIR /app

RUN apt-get update && \
    apt-get install -y default-jdk curl && \
    apt-get clean

# Download Flink Kafka connector
RUN mkdir -p /opt/flink/lib && \
    curl -L -o /opt/flink/lib/flink-sql-connector-kafka-3.0.2-1.18.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.18/flink-sql-connector-kafka-3.0.2-1.18.jar

COPY flink-job/requirements.txt .

RUN pip install --retries 10 --timeout 1000 --no-cache-dir -r requirements.txt

COPY flink-job/ .
COPY shared /app/shared

CMD ["python", "job.py"]