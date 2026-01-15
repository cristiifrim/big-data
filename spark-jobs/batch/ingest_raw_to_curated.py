"""
Spark job to ingest raw CSV from HDFS and convert to curated Parquet format.
This job:
1. Reads CSV from /data/raw/
2. Applies schema enforcement
3. Filters for parameterWaterBodyCategory == 'GW'
4. Drops null columns
5. Writes Parquet to /data/curated/ partitioned by date
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, year, month, when
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, 
    IntegerType, TimestampType, LongType
)
import sys
import os


def create_raw_schema():
    """Define schema for raw CSV data."""
    return StructType([
        StructField("monitoringSiteIdentifier", StringType(), True),
        StructField("monitoringSiteIdentifierScheme", StringType(), True),
        StructField("parameterWaterBodyCategory", StringType(), True),
        StructField("observedPropertyDeterminandCode", StringType(), True),
        StructField("procedureAnalysedFraction", StringType(), True),
        StructField("procedureAnalysedMedia", StringType(), True),
        StructField("resultUom", StringType(), True),
        StructField("phenomenonTimeSamplingDate", StringType(), True),
        StructField("resultObservedValue", DoubleType(), True),
        StructField("resultQualityObservedValueBelowLOQ", IntegerType(), True),
        StructField("procedureLOQValue", DoubleType(), True),
        StructField("procedureAnalyticalMethod", StringType(), True),
        StructField("parameterSampleDepth", DoubleType(), True),
        StructField("resultObservationStatus", StringType(), True),
        StructField("Remarks", StringType(), True),
        StructField("metadata_versionId", StringType(), True),
        StructField("metadata_beginLifeSpanVersion", StringType(), True),
        StructField("metadata_statusCode", StringType(), True),
        StructField("metadata_observationStatus", StringType(), True),
        StructField("metadata_statements", StringType(), True),
        StructField("UID", LongType(), True),
    ])


def main():
    hdfs_namenode = os.getenv('HDFS_NAMENODE', 'hdfs://namenode:8020')
    raw_path = os.getenv('RAW_PATH', f'{hdfs_namenode}/data/raw/processed_large_dataset.csv')
    curated_path = os.getenv('CURATED_PATH', f'{hdfs_namenode}/data/curated/')
    
    spark = SparkSession.builder \
        .appName("IngestRawToCurated") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    print(f"Reading raw CSV from: {raw_path}")
    print(f"Writing curated Parquet to: {curated_path}")
    
    schema = create_raw_schema()
    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "false") \
        .schema(schema) \
        .csv(raw_path)
    
    print(f"Raw data count: {df.count()}")
    
    df_gw = df.filter(col("parameterWaterBodyCategory") == "GW")
    print(f"After filtering for GW: {df_gw.count()}")
    
    columns_to_drop = [
        "parameterSampleDepth",
        "procedureAnalyticalMethod",
        "resultObservationStatus",
        "Remarks",
        "metadata_statements",
        "procedureLOQValue",
        "resultQualityObservedValueBelowLOQ"
    ]
    
    df_curated = df_gw.drop(*columns_to_drop)
    
    df_curated = df_curated.withColumn(
        "sampling_date",
        to_date(col("phenomenonTimeSamplingDate"), "yyyy-MM-dd HH:mm:ss.SSS")
    )
    
    df_curated = df_curated.withColumn("year", year(col("sampling_date"))) \
                           .withColumn("month", month(col("sampling_date")))
    
    print("Sample of curated data:")
    df_curated.select(
        "monitoringSiteIdentifier",
        "parameterWaterBodyCategory",
        "resultObservedValue",
        "sampling_date",
        "year",
        "month"
    ).show(5)
    
    print(f"Writing curated data to {curated_path}...")
    df_curated.write \
        .mode("overwrite") \
        .partitionBy("year", "month") \
        .parquet(curated_path)
    
    print("Ingestion complete!")
    
    print("\nPartition summary:")
    df_curated.groupBy("year", "month").count().orderBy("year", "month").show()
    
    spark.stop()


if __name__ == "__main__":
    main()
