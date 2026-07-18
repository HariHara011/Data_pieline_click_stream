# Real-Time Clickstream Data Platform Architecture

This document details the architectural design, component breakdown, and data lifecycle of the local, containerized Event Streaming & Analytics Platform. 

Designed as a modern, decoupled architecture, this platform demonstrates how high-throughput clickstream data can be ingested, processed, stored, and analyzed using industry-standard tools.

---

## 1. System Architecture

Below is the end-to-end architecture of the clickstream data platform. It illustrates the flow of events from the source simulation to the final SQL query layer, managed by a centralized orchestration engine.

```mermaid
graph TD
    %% Define styles
    classDef source fill:#E1F5FE,stroke:#039BE5,stroke-width:2px,color:#01579B;
    classDef stream fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
    classDef storage fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
    classDef query fill:#EDE7F6,stroke:#5E35B1,stroke-width:2px,color:#4A148C;
    classDef orchestrate fill:#FCE4EC,stroke:#D81B60,stroke-width:2px,color:#880E4F;

    %% Components
    subgraph Data_Generation ["1. Data Generation"]
        Producer["Python Event Simulator<br/>(producer/app.py)"]:::source
    end

    subgraph Streaming_Ingestion ["2. Streaming Ingestion"]
        Kafka["Apache Kafka Topic<br/>(user_events in KRaft Mode)"]:::stream
    end

    subgraph Processing_Layer ["3. Stream Processing"]
        Spark["PySpark Structured Streaming<br/>(spark_transform.py)"]:::stream
    end

    subgraph Storage_Layer ["4. Serving Database"]
        Postgres["PostgreSQL Database<br/>(raw_user_events table)"]:::storage
    end

    subgraph Query_Serving ["5. Query & Analytics"]
        Trino["Trino Query Engine<br/>(SQL Query Interface)"]:::query
    end

    subgraph Orchestration ["Orchestration"]
        Airflow["Apache Airflow Standalone<br/>(spark_transform_dag.py)"]:::orchestrate
    end

    %% Relations & Flows
    Producer -->|Publish JSON Events| Kafka
    Kafka -->|Consume raw bytes| Spark
    Spark -->|Parse JSON & Append processed_at| Spark
    Spark -->|Write batch via JDBC| Postgres
    
    %% Trino connections
    Trino -->|SQL query postgres catalog| Postgres
    Trino -->|SQL query kafka catalog| Kafka

    %% Airflow Orchestration triggers
    Airflow -->|Trigger Spark Submit Job| Spark
```

---

## 2. Component Design & Responsibilities

### Ingestion Layer (Kafka)
- **Engine**: Apache Kafka `v7.4.0` running in **KRaft Mode** (Kafka Raft Metadata Mode), eliminating the need for a separate Apache ZooKeeper coordinator.
- **Topic**: `user_events` configured with a single partition (for local dev setup).
- **Configurations**:
  - Exposes port `9092` for container-to-container communication.
  - Exposes port `29092` for the host computer to publish messages to Kafka.
  - Limits memory JVM options (`KAFKA_HEAP_OPTS: "-Xmx256M -Xms256M"`) to run efficiently on low-resource developer environments.

### Ingestion Simulator (Python Producer)
- **Role**: Simulates live e-commerce clickstream events.
- **Payload**: Generates synthetic, structured JSON events capturing:
  - `user_id`: A unique string identifier (`user_100` to `user_199`).
  - `event_type`: Actions such as `page_view`, `click`, `add_to_cart`, `purchase`, or `logout`.
  - `page`: Visited endpoints (e.g. `/home`, `/cart`, `/confirmation`) dynamically matched to event types (e.g., `purchase` always correlates to `/confirmation`).
  - `timestamp`: UTC timestamp of the event generation.
  - `ip_address`: Randomly generated IPv4 addresses.

### Stream Processing Layer (PySpark)
- **Engine**: Apache Spark Structured Streaming (`v3.4.0`) executing a Python script (`spark_transform.py`).
- **Processing Strategy**: 
  - **Schema Enforcement**: Explicitly parses JSON payloads into a structured DataFrame schema (defining data types like `StringType`).
  - **Enrichment**: Adds a metadata field `processed_at` representing the system timestamp of ingestion. This allows tracking end-to-end ingestion latency.
  - **Trigger Mode (`availableNow`)**: Unlike a 24/7 continuous stream that occupies executor slots indefinitely, the streaming query runs with `.trigger(availableNow=True)`. This processes all available messages in Kafka as a micro-batch and terminates, conserving system resources.
  - **State Management**: Uses checkpointing (`/tmp/spark_checkpoints_events`) in PostgreSQL-JDBC to guarantee *at-least-once* delivery semantics across restarts.

### Database / Persistence Layer (PostgreSQL)
- **Engine**: PostgreSQL `15-alpine` database.
- **Roles**:
  1. **Analytics Storage (`analytics` DB)**: Serves as the destination sink for processed events. Spark writes data via JDBC into the `raw_user_events` table.
  2. **Metadata DB (`airflow` DB)**: Houses the persistent database schemas required by Apache Airflow to monitor and orchestrate DAGs.

### Orchestration Layer (Apache Airflow)
- **Engine**: Apache Airflow Standalone container running a local python dag (`spark_transform_dag.py`).
- **DAG Workflow**: 
  - Triggers every 5 minutes (`*/5 * * * *`).
  - Uses `BashOperator` to execute `spark-submit` inside the Airflow container.
  - Deploys Spark execution, pulls Kafka events, writes to Postgres, saves state, and terminates.

### Serving Query Layer (Trino / Presto)
- **Engine**: Trino `v418` SQL query engine.
- **Data Federation**: Configured with two primary catalogs:
  1. **PostgreSQL Catalog (`postgresql.properties`)**: Connects to the serving database `analytics`, allowing analysts to execute SQL queries on the table `raw_user_events`.
  2. **Kafka Catalog (`kafka.properties`)**: Connects directly to Kafka. Trino uses a custom table description file (`trino/etc/kafka/user_events.json`) to map the unstructured raw Kafka topics into SQL-queryable virtual tables. This enables developers to inspect the Kafka topic directly using standard SQL `SELECT` queries without writing a single line of Python.

---

## 3. Data Lifecycle & Schema Mappings

Below is the transformation journey of a clickstream event as it traverses the data pipeline:

### A. Raw Kafka Event (JSON)
Published by the Python simulator to Kafka topic `user_events`:
```json
{
  "user_id": "user_145",
  "event_type": "add_to_cart",
  "page": "/cart",
  "timestamp": "2026-07-18T11:40:00.045Z",
  "ip_address": "192.168.1.84"
}
```

### B. Transformed Spark DataFrame Schema
Enforced and enriched during Spark Streaming execution:
```
root
 |-- user_id: string (nullable = true)
 |-- event_type: string (nullable = true)
 |-- page: string (nullable = true)
 |-- timestamp: string (nullable = true)
 |-- ip_address: string (nullable = true)
 |-- processed_at: timestamp (nullable = false)
```

### C. Persistent Storage (Postgres Table `raw_user_events`)
The schema automatically created and appended to in PostgreSQL:
| Column Name | Data Type | Description |
| :--- | :--- | :--- |
| `user_id` | `VARCHAR` | Unique ID of the interacting user |
| `event_type` | `VARCHAR` | Type of event (e.g. click, purchase) |
| `page` | `VARCHAR` | Page URL path |
| `timestamp` | `VARCHAR` | Event generation timestamp |
| `ip_address` | `VARCHAR` | User's IPv4 address |
| `processed_at` | `TIMESTAMP` | Server ingestion metadata timestamp |

---

## 4. Production Scalability Roadmap

To migrate this development sandbox into a secure, fault-tolerant production environment, the following AWS-native architecture modifications are recommended:

```mermaid
graph TD
    classDef cloud fill:#E1F5FE,stroke:#0288D1,stroke-width:2px,color:#01579B;
    classDef cloud_db fill:#E8F5E9,stroke:#388E3C,stroke-width:2px,color:#1B5E20;

    Apps["E-Commerce Web Clients"]:::cloud -->|Ingest API| APIGateway["AWS API Gateway + Lambda"]:::cloud
    APIGateway -->|Write| MSK["Amazon MSK (Managed Kafka)"]:::cloud
    
    MSK -->|Stream Ingest| EMR["EMR Serverless / Databricks"]:::cloud
    
    EMR -->|Write Delta Lake / Iceberg| S3["AWS S3 Data Lake (Bronze/Silver)"]:::cloud
    
    S3 -->|ELT / Modeling (dbt)| Snowflake["Snowflake / AWS Redshift (Gold Layer)"]:::cloud
    
    MWAA["Amazon MWAA (Managed Airflow)"]:::cloud_db -.->|Orchestrate| EMR
    MWAA -.->|Orchestrate| Snowflake
    
    Athena["Amazon Athena / Trino"]:::cloud_db -->|Federated Query| S3
```

### Key Architectural Transformations:
1. **Ingestion Service**: Replace the Python app simulation with an API Gateway backed by AWS Lambda/Kinesis to route production clickstream events securely.
2. **Managed Broker**: Migrate local Kafka to **Amazon MSK** (Managed Streaming for Apache Kafka) spread across 3 Availability Zones for high availability.
3. **Data Lake & Compute**:
   - Write raw data from Spark directly to **Amazon S3** in open table formats (e.g., Apache Iceberg or Delta Lake) as a Bronze layer.
   - Use **Amazon EMR Serverless** or **Databricks** for auto-scaling spark-submit jobs.
4. **Data Warehouse (Gold Layer)**: Use **Snowflake** or **Amazon Redshift** as the analytical warehouse, using **dbt** (Data Build Tool) for modular, testable ELT transformations.
5. **Orchestration**: Shift Airflow to **Amazon MWAA** (Managed Workflows for Apache Airflow) to eliminate container maintenance overhead.
6. **Query & Federation**: Maintain **Trino** or migrate to **Amazon Athena** for low-latency ad-hoc SQL querying over S3 data lake files.
7. **Security**: Ensure encryption at rest (KMS) and in-transit (TLS), isolate networks using VPC Private Subnets, and authenticate service connections via AWS IAM role mapping.
