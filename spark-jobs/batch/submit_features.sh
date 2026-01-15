#!/bin/bash

SPARK_MASTER=${SPARK_MASTER:-"spark://spark-master:7077"}
HDFS_NAMENODE=${HDFS_NAMENODE:-"hdfs://namenode:8020"}
CURATED_PATH=${CURATED_PATH:-"${HDFS_NAMENODE}/data/curated/"}
FEATURES_PATH=${FEATURES_PATH:-"${HDFS_NAMENODE}/data/features/"}

echo "Submitting feature engineering job..."
echo "Spark Master: ${SPARK_MASTER}"
echo "Curated Path: ${CURATED_PATH}"
echo "Features Path: ${FEATURES_PATH}"

${SPARK_HOME}/bin/spark-submit \
    --master ${SPARK_MASTER} \
    --deploy-mode client \
    --driver-memory 2g \
    --executor-memory 2g \
    --executor-cores 2 \
    --packages org.apache.spark:spark-mllib_2.12:3.3.0 \
    --conf spark.sql.adaptive.enabled=true \
    --conf spark.sql.adaptive.coalescePartitions.enabled=true \
    --conf spark.hadoop.fs.defaultFS=${HDFS_NAMENODE} \
    /app/spark-jobs/batch/feature_engineering.py

echo "Job completed with exit code: $?"
