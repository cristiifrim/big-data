#!/bin/bash

SPARK_MASTER=${SPARK_MASTER:-"spark://spark-master:7077"}
KAFKA_BROKER=${KAFKA_BROKER:-"kafka:29092"}
KAFKA_TOPIC=${KAFKA_TOPIC:-"groundwater-measurements"}
HDFS_NAMENODE=${HDFS_NAMENODE:-"hdfs://namenode:8020"}
CHECKPOINT_PATH=${CHECKPOINT_PATH:-"${HDFS_NAMENODE}/checkpoints/streaming_scoring/"}
PREDICTIONS_HDFS_PATH=${PREDICTIONS_HDFS_PATH:-"${HDFS_NAMENODE}/data/predictions/streaming/"}

POSTGRES_HOST=${POSTGRES_HOST:-"postgres"}
POSTGRES_PORT=${POSTGRES_PORT:-"5432"}
POSTGRES_DB=${POSTGRES_DB:-"groundwater"}
POSTGRES_USER=${POSTGRES_USER:-"postgres"}
POSTGRES_PASSWORD=${POSTGRES_PASSWORD:-"postgres"}

echo "Submitting streaming scoring job..."
echo "Spark Master: ${SPARK_MASTER}"
echo "Kafka: ${KAFKA_BROKER}/${KAFKA_TOPIC}"
echo "Checkpoint: ${CHECKPOINT_PATH}"
echo "PostgreSQL: ${POSTGRES_HOST}:${POSTGRES_PORT}/${POSTGRES_DB}"

export CLASSPATH=$(cat /tmp/hadoop-classpath.txt 2>/dev/null || echo "")

${SPARK_HOME}/bin/spark-submit \
    --master ${SPARK_MASTER} \
    --deploy-mode client \
    --driver-memory 2g \
    --executor-memory 2g \
    --executor-cores 2 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,org.postgresql:postgresql:42.7.1 \
    --conf spark.sql.adaptive.enabled=true \
    --conf spark.sql.streaming.checkpointLocation=${CHECKPOINT_PATH} \
    --conf spark.hadoop.fs.defaultFS=${HDFS_NAMENODE} \
    --conf spark.executor.extraJavaOptions=-Dfile.encoding=UTF-8 \
    --conf spark.driver.extraJavaOptions=-Dfile.encoding=UTF-8 \
    /app/spark-jobs/streaming/streaming_scoring.py

echo "Streaming job completed with exit code: $?"
