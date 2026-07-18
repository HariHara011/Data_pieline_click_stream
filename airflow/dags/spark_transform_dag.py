from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# Define the DAG
dag = DAG(
    'spark_kafka_transform',
    default_args=default_args,
    description='Orchestrates local Spark job to ingest Kafka clickstream data into PostgreSQL',
    schedule_interval='*/5 * * * *',  # Trigger every 5 minutes
    catchup=False,
    max_active_runs=1,
)

# Task to execute the PySpark script locally inside the Airflow container
run_spark_job = BashOperator(
    task_id='run_pyspark_transform',
    bash_command="""
    spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
    /opt/spark_jobs/spark_transform.py
    """,
    dag=dag,
)

run_spark_job
