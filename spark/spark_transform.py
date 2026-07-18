import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType

# Configuration
KAFKA_BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")
POSTGRES_URL = os.getenv("POSTGRES_URL")
CHECKPOINT_DIR = "/tmp/spark_checkpoints_events"

# Spark Schema for JSON clickstream data
schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("page", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("ip_address", StringType(), True)
])

def main():
    print(f"Starting PySpark job connecting to Kafka brokers at: {KAFKA_BROKERS}")
    
    # Initialize Spark Session with Kafka connector & Postgres JDBC driver packages
    spark = SparkSession.builder \
        .appName("KafkaToPostgresTransform") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,org.postgresql:postgresql:42.6.0") \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.driver.memory", "512m")\
        .config("spark.executor.memory", "512m")\
        .getOrCreate()
        
    print("Spark Session initialized successfully.")

    try:
        # Read streaming events from Kafka topic
        df = spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BROKERS) \
            .option("subscribe", "user_events") \
            .option("startingOffsets", "earliest") \
            .load()

        # Parse the JSON string from raw value bytes
        parsed_df = df.selectExpr("CAST(value AS STRING) as json_str") \
            .select(from_json(col("json_str"), schema).alias("data")) \
            .select("data.*")

        # Function to write micro-batches to PostgreSQL database via JDBC
        def write_to_postgres(batch_df, batch_id):
            record_count = batch_df.count()
            if record_count > 0:
                print(f"Batch ID {batch_id}: Processing {record_count} records.")
                
                # Transformation: Add processed timestamp to track ingestion latency
                transformed_df = batch_df.withColumn("processed_at", current_timestamp())
                
                # Write to postgres
                transformed_df.write \
                    .format("jdbc") \
                    .option("url", POSTGRES_URL) \
                    .option("dbtable", "raw_user_events") \
                    .option("user", POSTGRES_USER) \
                    .option("password", POSTGRES_PASSWORD) \
                    .option("driver", "org.postgresql.Driver") \
                    .mode("append") \
                    .save()
                print(f"Batch ID {batch_id}: Successfully written to Postgres.")
            else:
                print(f"Batch ID {batch_id}: No new records found.")

        # Run stream query in availableNow mode (acts as a batch, processes new data, and terminates)
        print("Starting stream processing query...")
        query = parsed_df.writeStream \
            .foreachBatch(write_to_postgres) \
            .option("checkpointLocation", CHECKPOINT_DIR) \
            .trigger(availableNow=True) \
            .start()

        query.awaitTermination()
        print("All available Kafka events have been processed and saved to PostgreSQL successfully.")
        
    except Exception as e:
        print(f"An error occurred during Spark processing: {e}")
        raise e
    finally:
        spark.stop()
        print("Spark session stopped.")

if __name__ == "__main__":
    main()
