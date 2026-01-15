#!/bin/bash

SPARK_MASTER=${SPARK_MASTER:-"spark://spark-master:7077"}
HDFS_NAMENODE=${HDFS_NAMENODE:-"hdfs://namenode:8020"}
RAW_PATH=${RAW_PATH:-"${HDFS_NAMENODE}/data/raw/processed_large_dataset.csv"}
CURATED_PATH=${CURATED_PATH:-"${HDFS_NAMENODE}/data/curated/"}

echo "Submitting ingest job..."
echo "Spark Master: ${SPARK_MASTER}"
echo "Raw Path: ${RAW_PATH}"
echo "Curated Path: ${CURATED_PATH}"

${SPARK_HOME}/bin/spark-submit \
    --master ${SPARK_MASTER} \
    --deploy-mode client \
    --driver-memory 2g \
    --executor-memory 2g \
    --executor-cores 2 \
    --conf spark.sql.adaptive.enabled=true \
    --conf spark.sql.adaptive.coalescePartitions.enabled=true \
    --conf spark.hadoop.fs.defaultFS=${HDFS_NAMENODE} \
    /app/spark-jobs/batch/ingest_raw_to_curated.py

echo "Job completed with exit code: $?"
