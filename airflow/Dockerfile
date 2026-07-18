FROM apache/airflow:2.7.1-python3.10

USER root
# Install Java (OpenJDK 17) required for PySpark
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set Java Home environment variable
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

USER airflow
# Install PySpark, psycopg2-binary, and kafka-python for the data transformation pipeline
RUN pip install --no-cache-dir pyspark==3.4.0 psycopg2-binary kafka-python
