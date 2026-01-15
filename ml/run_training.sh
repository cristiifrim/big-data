#!/bin/bash

echo "Starting ML training..."
echo "HDFS_NAMENODE: ${HDFS_NAMENODE}"
echo "FEATURES_PATH: ${FEATURES_PATH}"
echo "MODEL_VERSION: ${MODEL_VERSION}"

python train.py
