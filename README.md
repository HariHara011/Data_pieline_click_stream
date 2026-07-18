# Data Pipeline Project

This project builds a simple real-time data pipeline that ingests user event data, processes it with Spark Streaming, stores it in PostgreSQL, and allows querying through Trino. Airflow is used to schedule and orchestrate the workflow.

## Architecture

```text
                 Python Producer
                        │
                        ▼
                  Kafka Topic
                 (user_events)
                        │
                        ▼
              Spark Structured Streaming
                        │
          Parse JSON + Transform Data
                        │
                        ▼
               PostgreSQL Database
                        │
                        ▼
                    Trino Query
                        ▲
                        │
                 Airflow Scheduler
```

## How the Pipeline Works

1. Producer
   - A Python producer sends user event data into Kafka.
   - Each event typically contains fields such as user ID, event type, page, timestamp, and IP address.

2. Kafka
   - Kafka acts as the message broker between the producer and the stream processing layer.
   - Events are stored in the topic named user_events.

3. Spark Streaming
   - Spark reads the incoming stream from Kafka.
   - It parses the JSON payload, transforms the data, and prepares it for storage.
   - This step is responsible for cleaning and organizing the incoming events.

4. PostgreSQL
   - Processed data is written into a PostgreSQL table.
   - PostgreSQL serves as the persistent storage layer for analytics and downstream querying.

5. Trino
   - Trino provides a SQL interface to query the data stored in PostgreSQL.
   - It allows analysts and applications to run SQL queries over the processed data.

6. Airflow
   - Airflow schedules and manages the pipeline workflow.
   - It helps orchestrate the jobs and ensures the process runs in the intended order.

## Components

- Producer: Python application that generates event data
- Kafka: Event streaming platform
- Spark: Streaming engine for processing events
- PostgreSQL: Relational database for storing processed data
- Trino: Distributed SQL query engine for querying data
- Airflow: Workflow orchestration and scheduling

## Project Goal

The goal of this project is to demonstrate a practical end-to-end streaming architecture using modern data engineering tools.
