#!/bin/bash

export CLASSPATH=$(cat /tmp/hadoop-classpath.txt)

SPARK_MASTER=${SPARK_MASTER:-"spark://spark-master:7077"}
HDFS_NAMENODE=${HDFS_NAMENODE:-"hdfs://namenode:8020"}
FEATURES_PATH=${FEATURES_PATH:-"${HDFS_NAMENODE}/data/features/"}
MODELS_PATH=${MODELS_PATH:-"${HDFS_NAMENODE}/models/"}
METRICS_PATH=${METRICS_PATH:-"${HDFS_NAMENODE}/data/metrics/"}
PREDICTIONS_HDFS_PATH=${PREDICTIONS_HDFS_PATH:-"${HDFS_NAMENODE}/data/predictions/batch/"}

export METRICS_PATH

POSTGRES_HOST=${POSTGRES_HOST:-"postgres"}
POSTGRES_PORT=${POSTGRES_PORT:-"5432"}
POSTGRES_DB=${POSTGRES_DB:-"groundwater"}
POSTGRES_USER=${POSTGRES_USER:-"postgres"}
POSTGRES_PASSWORD=${POSTGRES_PASSWORD:-"postgres"}

echo "Submitting batch scoring job..."
echo "Spark Master: ${SPARK_MASTER}"
echo "Features Path: ${FEATURES_PATH}"
echo "Models Path: ${MODELS_PATH}"
echo "PostgreSQL: ${POSTGRES_HOST}:${POSTGRES_PORT}/${POSTGRES_DB}"

${SPARK_HOME}/bin/spark-submit \
    --master ${SPARK_MASTER} \
    --deploy-mode client \
    --driver-memory 2g \
    --executor-memory 2g \
    --executor-cores 2 \
    --packages org.postgresql:postgresql:42.7.1 \
    --conf spark.sql.adaptive.enabled=true \
    --conf spark.sql.adaptive.coalescePartitions.enabled=true \
    --conf spark.hadoop.fs.defaultFS=${HDFS_NAMENODE} \
    --conf spark.executor.extraJavaOptions=-Dfile.encoding=UTF-8 \
    --conf spark.driver.extraJavaOptions=-Dfile.encoding=UTF-8 \
    --conf spark.executorEnv.METRICS_PATH=${METRICS_PATH} \
    --conf spark.driverEnv.METRICS_PATH=${METRICS_PATH} \
    /app/spark-jobs/batch/batch_scoring.py

echo "Job completed with exit code: $?"
