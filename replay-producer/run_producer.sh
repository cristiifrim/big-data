#!/bin/bash

echo "Starting Kafka replay producer..."
echo "KAFKA_BROKER: ${KAFKA_BROKER}"
echo "KAFKA_TOPIC: ${KAFKA_TOPIC}"
echo "HDFS_NAMENODE: ${HDFS_NAMENODE}"
echo "HDFS_PATH: ${HDFS_PATH}"
echo "REPLAY_SPEED: ${REPLAY_SPEED}"

python producer.py
