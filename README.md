# Weather Stations Streaming Pipeline

A streaming data pipeline for weather-station readings, built in Java with Apache Kafka, Apache Parquet, Elasticsearch and Kibana, and run with Docker Compose.

This was a **team course project** at Alexandria University (2025). It is a fork of the team repository [TaMaN2031A/DDIA](https://github.com/TaMaN2031A/DDIA). My work is on the `Central-Base` branch, which is the default branch of this fork.

## How it works

1. Ten simulated weather stations publish status readings to Apache Kafka.
2. The **central station** consumes the stream, archives every reading to Parquet files partitioned by station and date, and forwards each station's latest reading to a Bitcask key-value store over REST.
3. Readings are indexed into **Elasticsearch** and explored in **Kibana**.
4. Each service runs in its own container, and the whole system is started with **Docker Compose**.

## My contribution

- **Central-station service** (`central_station/`): the Kafka consumer, Parquet archiving partitioned by station and date, and the REST client that forwards each station's latest reading to the team's Bitcask store.
- **Elasticsearch / Kibana indexing**: bulk indexing with retries (`ElasticClient`) and a standalone Parquet-to-Elasticsearch indexer (`elasticsearch_indexer/`).
- **Profiling**: JFR (Java Flight Recorder) profiling tooling (`run_jfr_profiling.sh`).
- **Containerisation**: multi-stage Dockerfiles (`docker/`) and the Docker Compose setup (`docker-compose.yml`).

The other services, including the weather-station producers, the Bitcask key-value store and the rain-trigger stream processor, were built by my teammates.

## Tech stack

Java, Maven, Apache Kafka, Apache Parquet, Elasticsearch, Kibana, Docker, Docker Compose
