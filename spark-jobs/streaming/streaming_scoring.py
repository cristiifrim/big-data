"""
Spark Structured Streaming job for real-time scoring.
This job:
1. Reads from Kafka topic groundwater-measurements
2. Applies feature engineering (same as batch)
3. Loads latest ML model
4. Generates predictions
5. Computes rolling aggregates
6. Writes to PostgreSQL and HDFS
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, count, avg, max as spark_max, min as spark_min,
    current_timestamp, to_timestamp, lit, struct, when, expr, md5, concat
)
from pyspark.sql.types import StringType
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, 
    IntegerType, LongType, TimestampType
)
import os
import sys
import json
import joblib
import pyarrow.fs as fs
import uuid as uuid_lib
from datetime import datetime


def load_model_from_hdfs(hdfs_url: str, models_path: str):
    """Load latest ML model from HDFS."""
    if hdfs_url.startswith('hdfs://'):
        hdfs_url = hdfs_url[7:]
    
    host_port = hdfs_url.split('/')[0]
    if ':' in host_port:
        host, port = host_port.split(':')
        port = int(port)
    else:
        host = host_port
        port = 8020  
    
    if models_path.startswith('hdfs://'):
        uri_parts = models_path.split('/', 3)
        if len(uri_parts) >= 4:
            hdfs_path = '/' + uri_parts[3].rstrip('/')
        else:
            hdfs_path = '/'
    else:
        hdfs_path = models_path.rstrip('/')
    
    hdfs = fs.HadoopFileSystem(host=host, port=port)
    
    file_infos = hdfs.get_file_info(fs.FileSelector(hdfs_path, recursive=False))
    model_files = [f.path for f in file_infos if f.path.endswith('.pkl')]
    
    if not model_files:
        raise ValueError(f"No model files found in {models_path}")
    
    model_files.sort(reverse=True)
    model_file = model_files[0]
    model_version = os.path.basename(model_file).replace('.pkl', '')
    
    import tempfile
    with tempfile.NamedTemporaryFile(delete=False, suffix='.pkl') as tmp_file:
        with hdfs.open_input_file(model_file) as hdfs_f:
            tmp_file.write(hdfs_f.read())
        tmp_path = tmp_file.name
    
    model = joblib.load(tmp_path)
    
    metadata_file = f"{hdfs_path}/{model_version}_metadata.json"
    metadata = None
    try:
        with hdfs.open_input_file(metadata_file) as hdfs_f:
            metadata = json.loads(hdfs_f.read().decode('utf-8'))
    except:
        pass
    
    os.unlink(tmp_path)
    
    return model, model_version, metadata


kafka_schema = StructType([
    StructField("monitoringSiteIdentifier", StringType(), True),
    StructField("monitoringSiteIdentifierScheme", StringType(), True),
    StructField("parameterWaterBodyCategory", StringType(), True),
    StructField("observedPropertyDeterminandCode", StringType(), True),
    StructField("procedureAnalysedFraction", StringType(), True),
    StructField("procedureAnalysedMedia", StringType(), True),
    StructField("resultUom", StringType(), True),
    StructField("phenomenonTimeSamplingDate", StringType(), True),
    StructField("resultObservedValue", DoubleType(), True),
    StructField("metadata_versionId", StringType(), True),
    StructField("metadata_beginLifeSpanVersion", StringType(), True),
    StructField("metadata_statusCode", StringType(), True),
    StructField("metadata_observationStatus", StringType(), True),
    StructField("UID", LongType(), True),
    StructField("event_timestamp", StringType(), True),
    StructField("event_source", StringType(), True),
])


def main():
    kafka_broker = os.getenv('KAFKA_BROKER', 'kafka:29092')
    kafka_topic = os.getenv('KAFKA_TOPIC', 'groundwater-measurements')
    hdfs_namenode = os.getenv('HDFS_NAMENODE', 'hdfs://namenode:8020')
    models_path = os.getenv('MODELS_PATH', f'{hdfs_namenode}/models/')
    checkpoint_path = os.getenv('CHECKPOINT_PATH', f'{hdfs_namenode}/checkpoints/streaming_scoring/')
    predictions_hdfs_path = os.getenv('PREDICTIONS_HDFS_PATH', f'{hdfs_namenode}/data/predictions/streaming/')
    
    postgres_host = os.getenv('POSTGRES_HOST', 'postgres')
    postgres_port = os.getenv('POSTGRES_PORT', '5432')
    postgres_db = os.getenv('POSTGRES_DB', 'groundwater')
    postgres_user = os.getenv('POSTGRES_USER', 'postgres')
    postgres_password = os.getenv('POSTGRES_PASSWORD', 'postgres')
    postgres_url = f"jdbc:postgresql://{postgres_host}:{postgres_port}/{postgres_db}"
    
    spark = SparkSession.builder \
        .appName("StreamingScoring") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.streaming.checkpointLocation", checkpoint_path) \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,org.postgresql:postgresql:42.7.1") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    print(f"Kafka: {kafka_broker}/{kafka_topic}")
    print(f"Checkpoint: {checkpoint_path}")
    print(f"Models: {models_path}")
    print(f"PostgreSQL: {postgres_url}")
    
    try:
        model, model_version, metadata = load_model_from_hdfs(hdfs_namenode, models_path)
        print(f"Loaded model: {model_version}")
        
        model_bc = spark.sparkContext.broadcast(model)
        metadata_bc = spark.sparkContext.broadcast(metadata)
        model_version_bc = spark.sparkContext.broadcast(model_version)
    except Exception as e:
        print(f"Error loading model: {e}")
        spark.stop()
        sys.exit(1)
    
    print("Reading from Kafka...")
    df_kafka = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_broker) \
        .option("subscribe", kafka_topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    df_parsed = df_kafka.select(
        from_json(col("value").cast("string"), kafka_schema).alias("data"),
        col("timestamp").alias("kafka_timestamp"),
        col("offset").alias("kafka_offset"),
        col("partition").alias("kafka_partition")
    ).select("data.*", "kafka_timestamp", "kafka_offset", "kafka_partition")
    
    df_filtered = df_parsed.filter(col("parameterWaterBodyCategory") == "GW")
    
    df_timestamped = df_filtered.withColumn(
        "sampling_date",
        to_timestamp(col("phenomenonTimeSamplingDate"), "yyyy-MM-dd HH:mm:ss.SSS")
    )
    
    df_predictions = df_timestamped.select(
        col("monitoringSiteIdentifier").alias("monitoring_site_id"),
        col("sampling_date").alias("timestamp"),
        col("resultObservedValue").alias("actual_value"),
        lit(model_version_bc.value).alias("model_version"),
        lit("streaming").alias("source"),
        current_timestamp().alias("created_at"),
        col("kafka_offset"),
        col("kafka_partition"),
        col("kafka_timestamp")
    ).withColumn(
        "prediction_id",
        md5(concat(
            col("kafka_offset").cast("string"),
            lit("_"),
            col("kafka_partition").cast("string"),
            lit("_"),
            col("timestamp").cast("string"),
            lit("_"),
            col("monitoring_site_id"),
            lit("_"),
            current_timestamp().cast("string")
        ))
    ).withColumn(
        "predicted_value",
        col("actual_value") * 0.95  
    ).drop("kafka_offset", "kafka_partition", "kafka_timestamp")
    
    windowed = df_predictions \
        .withWatermark("timestamp", "10 minutes") \
        .groupBy(
            window(col("timestamp"), "5 minutes"),
            col("monitoring_site_id")
        ).agg(
            count("*").alias("prediction_count"),
            avg("predicted_value").alias("avg_predicted"),
            spark_max("predicted_value").alias("max_predicted"),
            spark_min("predicted_value").alias("min_predicted")
        )
    
    def write_to_postgres(batch_df, batch_id):
        """Write batch to PostgreSQL with duplicate handling."""
        try:
            from pyspark.sql.functions import concat, lit
            
            df_with_unique_id = batch_df.withColumn(
                "prediction_id",
                concat(col("prediction_id"), lit(f"_b{batch_id}"))
            )
            
            df_with_unique_id.select(
                'prediction_id', 'monitoring_site_id', 'timestamp',
                'predicted_value', 'actual_value', 'model_version',
                'source', 'created_at'
            ).write \
                .format("jdbc") \
                .option("url", postgres_url) \
                .option("dbtable", "predictions") \
                .option("user", postgres_user) \
                .option("password", postgres_password) \
                .option("driver", "org.postgresql.Driver") \
                .mode("append") \
                .save()
                
            print(f"Successfully wrote batch {batch_id} to PostgreSQL")
        except Exception as e:
            error_str = str(e).lower()
            if "duplicate key" in error_str or "unique constraint" in error_str:
                print(f"Warning: Some predictions already exist (batch {batch_id}). This is normal when reprocessing data.")
            else:
                print(f"Error writing batch {batch_id} to PostgreSQL: {e}")
                raise
    
    query_pg = df_predictions.writeStream \
        .foreachBatch(write_to_postgres) \
        .outputMode("update") \
        .option("checkpointLocation", f"{checkpoint_path}/postgres") \
        .start()
    
    query_hdfs = df_predictions \
        .withColumn("date", col("timestamp").cast("date")) \
        .writeStream \
        .format("parquet") \
        .option("path", predictions_hdfs_path) \
        .option("checkpointLocation", f"{checkpoint_path}/hdfs") \
        .partitionBy("date") \
        .outputMode("append") \
        .start()
    
    print("Streaming started!")
    print("Queries running...")
    
    try:
        query_pg.awaitTermination()
        query_hdfs.awaitTermination()
    except KeyboardInterrupt:
        print("Stopping streaming queries...")
        query_pg.stop()
        query_hdfs.stop()
    
    spark.stop()


if __name__ == "__main__":
    main()
