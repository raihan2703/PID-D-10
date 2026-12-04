FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

COPY src/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# Pre-cache Spark Kafka JARs into image so container never depends on Maven download at runtime
RUN python3 -c "from pyspark.sql import SparkSession; SparkSession.builder.config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1').getOrCreate().stop()"

COPY src/ ./src/
COPY docker-compose.yml .
COPY src/pytest.ini ./pytest.ini

ENV PYTHONPATH=/app:/app/src
