"""
Spark job for feature engineering.
This job:
1. Reads curated data from /data/curated/
2. Drops additional metadata columns
3. Encodes categorical columns using StringIndexer
4. Extracts date features from phenomenonTimeSamplingDate
5. Writes feature table to /data/features/ partitioned by date
"""

from pyspark.sql import SparkSession
from pyspark.ml.feature import StringIndexer
from pyspark.sql.functions import (
    col, to_date, year, month, dayofyear, dayofmonth, dayofweek,
    when, regexp_replace
)
from pyspark.ml import Pipeline
import os


def create_string_indexers(df, categorical_cols):
    """Create StringIndexer transformers for categorical columns."""
    indexers = []
    output_cols = []
    
    for col_name in categorical_cols:
        indexer = StringIndexer(
            inputCol=col_name,
            outputCol=f"{col_name}_encoded",
            handleInvalid="keep"
        )
        indexers.append(indexer)
        output_cols.append(f"{col_name}_encoded")
    
    return indexers, output_cols


def main():
    hdfs_namenode = os.getenv('HDFS_NAMENODE', 'hdfs://namenode:8020')
    curated_path = os.getenv('CURATED_PATH', f'{hdfs_namenode}/data/curated/')
    features_path = os.getenv('FEATURES_PATH', f'{hdfs_namenode}/data/features/')
    
    spark = SparkSession.builder \
        .appName("FeatureEngineering") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    print(f"Reading curated data from: {curated_path}")
    print(f"Writing features to: {features_path}")
    
    df = spark.read.parquet(curated_path)
    print(f"Curated data count: {df.count()}")
    
    columns_to_drop = [
        "metadata_statusCode",
        "metadata_beginLifeSpanVersion",
        "procedureAnalysedFraction",
        "procedureAnalysedMedia",
        "metadata_observationStatus"
    ]
    
    existing_cols_to_drop = [c for c in columns_to_drop if c in df.columns]
    if existing_cols_to_drop:
        df = df.drop(*existing_cols_to_drop)
        print(f"Dropped columns: {existing_cols_to_drop}")
    
    df = df.withColumn(
        "sampling_date",
        to_date(col("phenomenonTimeSamplingDate"), "yyyy-MM-dd HH:mm:ss.SSS")
    )
    
    df = df.withColumn("year", year(col("sampling_date"))) \
           .withColumn("month", month(col("sampling_date"))) \
           .withColumn("day_of_year", dayofyear(col("sampling_date"))) \
           .withColumn("day_of_month", dayofmonth(col("sampling_date"))) \
           .withColumn("day_of_week", dayofweek(col("sampling_date")))
    
    categorical_cols = [
        "monitoringSiteIdentifier",
        "monitoringSiteIdentifierScheme",
        "observedPropertyDeterminandCode",
        "resultUom",
        "metadata_versionId"
    ]
    
    existing_categorical_cols = [c for c in categorical_cols if c in df.columns]
    
    if existing_categorical_cols:
        print(f"Encoding categorical columns: {existing_categorical_cols}")
        
        indexers, output_cols = create_string_indexers(df, existing_categorical_cols)
        pipeline = Pipeline(stages=indexers)
        
        model = pipeline.fit(df)
        df = model.transform(df)
        
        print("Categorical encoding complete")
    else:
        print("No categorical columns to encode")
    
    print("\nSample of feature data:")
    feature_cols = [
        "monitoringSiteIdentifier_encoded",
        "observedPropertyDeterminandCode_encoded",
        "resultUom_encoded",
        "year",
        "month",
        "day_of_year",
        "resultObservedValue"
    ]
    
    existing_feature_cols = [c for c in feature_cols if c in df.columns]
    if existing_feature_cols:
        df.select(existing_feature_cols).show(5)
    
    print("\nFeature schema:")
    df.printSchema()
    
    print(f"\nWriting features to {features_path}...")
    df.write \
        .mode("overwrite") \
        .partitionBy("year", "month") \
        .parquet(features_path)
    
    print("Feature engineering complete!")
    
    print("\nPartition summary:")
    df.groupBy("year", "month").count().orderBy("year", "month").show()
    
    print("\nFeature statistics:")
    if "resultObservedValue" in df.columns:
        df.select("resultObservedValue").describe().show()
    
    spark.stop()


if __name__ == "__main__":
    main()
