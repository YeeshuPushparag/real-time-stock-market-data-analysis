# Real Time Stock Market Data Analysis Project

## Overview
This repository contains multiple data pipelines built for processing stock tick data. It demonstrates the use of Apache Kafka, Apache Spark, Hive on HDFS, and Delta Lake for both streaming and batch data processing. The project showcases real-world data engineering concepts commonly used in financial services.

## Project Structure
```
financial_data_pipelines/
├── consumer.py                 # Kafka consumer script
├── producer.py                 # Kafka producer script
├── kafka_to_hive_pipeline.py   # Spark streaming pipeline writing to Hive on HDFS
├── spark_to_delta.py           # Spark batch pipeline writing to Delta Lake
└── README.md
```

## Technologies Used
- Apache Kafka: for messaging and real-time data ingestion
- Apache Spark: for batch and streaming data processing
- Hadoop HDFS: for distributed file storage
- Hive: for querying streaming data with SQL
- Delta Lake (Databricks): for batch processing and ACID-compliant storage

## Pipelines

### 1. Kafka to Hive (Streaming)
- Reads stock tick data from Kafka topics
- Computes rolling metrics (avg, min, max prices, volume) over 5-minute windows
- Writes streaming output to Hive tables stored on HDFS
- Ensures fault-tolerance using checkpointing

### 2. Spark to Delta (Batch)
- Reads historical or batch stock data from files or Databricks tables
- Computes stock metrics
- Writes output to Delta Lake tables (ACID-compliant, time-travel support)

## How to Run
1. Start Kafka broker and Zookeeper.
2. Start HDFS NameNode and DataNode.
3. Run `producer.py` to send sample stock tick data.
4. Run `consumer.py` to verify data in Kafka topics.
5. Run `kafka_to_hive_pipeline.py` to process streaming data into Hive.
6. Run `spark_to_delta.py` for batch processing into Delta Lake.

## Notes
- Streaming pipeline uses Spark Structured Streaming with Hive support.
- Batch pipeline uses Delta Lake in Databricks environment.
- Both pipelines demonstrate end-to-end data engineering concepts.

## Repository Goals
- Showcase practical implementation of streaming and batch data pipelines.
- Demonstrate integration of open-source tools with cloud services (Databricks, HDFS, Hive).
- Provide a clean, modular, and professional structure suitable for financial risk and analytics projects.

