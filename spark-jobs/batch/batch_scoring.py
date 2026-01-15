"""
Spark job for batch scoring.
This job:
1. Loads the latest ML model from HDFS
2. Reads features from /data/features/
3. Applies same preprocessing as training
4. Generates predictions
5. Writes predictions to HDFS and PostgreSQL
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, current_timestamp, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
from pyspark.sql import Row
import os
import sys
import json
import joblib
import pyarrow.fs as fs
import uuid as uuid_lib
import pandas as pd
import pyarrow as pa
from datetime import datetime

try:
    import psycopg2
    from psycopg2.extras import execute_values
    PSYCOPG2_AVAILABLE = True
except ImportError:
    PSYCOPG2_AVAILABLE = False
    print("Warning: psycopg2 not available. Metrics will not be saved to PostgreSQL.")


def load_model_from_hdfs(hdfs_url: str, models_path: str, model_version: str = None):
    """Load ML model from HDFS."""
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
    
    if model_version is None:
        file_infos = hdfs.get_file_info(fs.FileSelector(hdfs_path, recursive=False))
        model_files = [f.path for f in file_infos if f.path.endswith('.pkl')]
        
        if not model_files:
            raise ValueError(f"No model files found in {models_path}")
        
        model_files.sort(reverse=True)
        model_file = model_files[0]
        model_version = os.path.basename(model_file).replace('.pkl', '')
    else:
        model_file = f"{hdfs_path}/{model_version}.pkl"
    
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
        print(f"Warning: Could not load metadata from {metadata_file}")
    
    os.unlink(tmp_path)  
    
    return model, model_version, metadata


def load_metrics_from_hdfs(hdfs_url: str, metrics_path: str, model_version: str):
    """Load metrics JSON from HDFS."""
    if hdfs_url.startswith('hdfs://'):
        hdfs_url = hdfs_url[7:]
    
    host_port = hdfs_url.split('/')[0]
    if ':' in host_port:
        host, port = host_port.split(':')
        port = int(port)
    else:
        host = host_port
        port = 8020
    
    if metrics_path.startswith('hdfs://'):
        uri_parts = metrics_path.split('/', 3)
        if len(uri_parts) >= 4:
            hdfs_path = '/' + uri_parts[3].rstrip('/')
        else:
            hdfs_path = '/'
    else:
        hdfs_path = metrics_path.rstrip('/')
    
    hdfs = fs.HadoopFileSystem(host=host, port=port)
    
    metrics_file = f"{hdfs_path}/{model_version}_metrics.json"
    try:
        with hdfs.open_input_file(metrics_file) as hdfs_f:
            metrics = json.loads(hdfs_f.read().decode('utf-8'))
        print(f"Loaded metrics from: {metrics_file}")
        return metrics
    except Exception as e:
        print(f"Warning: Could not load metrics from {metrics_file}: {e}")
        return None


def save_metrics_to_postgres(spark, metrics, postgres_url, postgres_user, postgres_password):
    """Save metrics to PostgreSQL using direct psycopg2 connection (bypasses Spark serialization)."""
    if metrics is None:
        print("No metrics to save")
        return
    
    if not PSYCOPG2_AVAILABLE:
        print("Warning: psycopg2 not available. Cannot save metrics to PostgreSQL.")
        return
    
    try:
        training_date_str = metrics.get('training_date', datetime.now().isoformat())
        if isinstance(training_date_str, str):
            training_date = datetime.fromisoformat(training_date_str.replace('Z', '+00:00'))
        else:
            training_date = training_date_str
        
        jdbc_url = postgres_url.replace('jdbc:postgresql://', '')
        if '/' in jdbc_url:
            host_port, db_name = jdbc_url.split('/', 1)
            if ':' in host_port:
                host, port = host_port.split(':')
                port = int(port)
            else:
                host = host_port
                port = 5432
        else:
            host = jdbc_url.split(':')[0] if ':' in jdbc_url else jdbc_url
            port = int(jdbc_url.split(':')[1]) if ':' in jdbc_url else 5432
            db_name = 'groundwater'
        
        conn = psycopg2.connect(
            host=host,
            port=port,
            database=db_name,
            user=postgres_user,
            password=postgres_password
        )
        
        cur = conn.cursor()
        
        insert_sql = """
            INSERT INTO model_metrics (
                model_id, training_date, r2_score, rmse, mae,
                train_r2, train_rmse, train_mae,
                cross_val_mean, cross_val_std,
                feature_importance, hyperparameters,
                num_features, num_samples_train, num_samples_test
            ) VALUES (
                %s, %s, %s, %s, %s,
                %s, %s, %s,
                %s, %s,
                %s::jsonb, %s::jsonb,
                %s, %s, %s
            )
            ON CONFLICT (model_id) DO UPDATE SET
                training_date = EXCLUDED.training_date,
                r2_score = EXCLUDED.r2_score,
                rmse = EXCLUDED.rmse,
                mae = EXCLUDED.mae,
                train_r2 = EXCLUDED.train_r2,
                train_rmse = EXCLUDED.train_rmse,
                train_mae = EXCLUDED.train_mae,
                cross_val_mean = EXCLUDED.cross_val_mean,
                cross_val_std = EXCLUDED.cross_val_std,
                feature_importance = EXCLUDED.feature_importance,
                hyperparameters = EXCLUDED.hyperparameters,
                num_features = EXCLUDED.num_features,
                num_samples_train = EXCLUDED.num_samples_train,
                num_samples_test = EXCLUDED.num_samples_test,
                created_at = CURRENT_TIMESTAMP
        """
        
        cur.execute(insert_sql, (
            metrics.get('model_id'),
            training_date,
            float(metrics.get('r2_score', 0)),
            float(metrics.get('rmse', 0)),
            float(metrics.get('mae', 0)),
            float(metrics.get('train_r2')) if metrics.get('train_r2') is not None else None,
            float(metrics.get('train_rmse')) if metrics.get('train_rmse') is not None else None,
            float(metrics.get('train_mae')) if metrics.get('train_mae') is not None else None,
            float(metrics.get('cross_val_mean')) if metrics.get('cross_val_mean') is not None else None,
            float(metrics.get('cross_val_std')) if metrics.get('cross_val_std') is not None else None,
            json.dumps(metrics.get('feature_importance', {})),
            json.dumps(metrics.get('hyperparameters', {})),
            int(metrics.get('num_features', 0)) if metrics.get('num_features') is not None else None,
            int(metrics.get('num_samples_train', 0)) if metrics.get('num_samples_train') is not None else None,
            int(metrics.get('num_samples_test', 0)) if metrics.get('num_samples_test') is not None else None
        ))
        
        conn.commit()
        cur.close()
        conn.close()
        
        print(f"Saved metrics to PostgreSQL: {metrics.get('model_id')}")
    except Exception as e:
        error_str = str(e).lower()
        conn_exists = 'conn' in locals()
        
        if conn_exists:
            try:
                conn.rollback()
                if 'cur' in locals():
                    cur.close()
                conn.close()
            except:
                pass
        
        is_duplicate = False
        if PSYCOPG2_AVAILABLE:
            try:
                if isinstance(e, psycopg2.IntegrityError):
                    is_duplicate = True
            except:
                pass
        
        if not is_duplicate and ("duplicate key" in error_str or "unique constraint" in error_str):
            is_duplicate = True
        
        if is_duplicate:
            print(f"Note: Metrics for {metrics.get('model_id')} already exist in PostgreSQL (skipping)")
        else:
            print(f"Warning: Could not save metrics to PostgreSQL: {e}")


def main():
    hdfs_namenode = os.getenv('HDFS_NAMENODE', 'hdfs://namenode:8020')
    features_path = os.getenv('FEATURES_PATH', f'{hdfs_namenode}/data/features/')
    models_path = os.getenv('MODELS_PATH', f'{hdfs_namenode}/models/')
    metrics_path = os.getenv('METRICS_PATH', f'{hdfs_namenode}/data/metrics/')
    predictions_hdfs_path = os.getenv('PREDICTIONS_HDFS_PATH', f'{hdfs_namenode}/data/predictions/batch/')
    
    postgres_host = os.getenv('POSTGRES_HOST', 'postgres')
    postgres_port = os.getenv('POSTGRES_PORT', '5432')
    postgres_db = os.getenv('POSTGRES_DB', 'groundwater')
    postgres_user = os.getenv('POSTGRES_USER', 'postgres')
    postgres_password = os.getenv('POSTGRES_PASSWORD', 'postgres')
    
    postgres_url = f"jdbc:postgresql://{postgres_host}:{postgres_port}/{postgres_db}"
    
    model_version = os.getenv('MODEL_VERSION', None)
    
    spark = SparkSession.builder \
        .appName("BatchScoring") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.1") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    print(f"Loading model from: {models_path}")
    print(f"Reading features from: {features_path}")
    print(f"Writing predictions to: {predictions_hdfs_path}")
    print(f"PostgreSQL: {postgres_url}")
    
    try:
        model, model_version, metadata = load_model_from_hdfs(hdfs_namenode, models_path, model_version)
        print(f"Loaded model: {model_version}")
        if metadata:
            print(f"Model features: {metadata.get('num_features', 'unknown')}")
    except Exception as e:
        print(f"Error loading model: {e}")
        spark.stop()
        sys.exit(1)
    
    print("Reading features...")
    df_features = spark.read.parquet(features_path)
    print(f"Features count: {df_features.count()}")
    
    if metadata and 'feature_list' in metadata:
        feature_cols = metadata['feature_list']
        feature_cols = [c for c in feature_cols if c in df_features.columns]
    else:
        feature_cols = [c for c in df_features.columns 
                       if c not in ['resultObservedValue', 'monitoringSiteIdentifier', 
                                   'sampling_date', 'year', 'month', 'UID']]
    
    print(f"Using {len(feature_cols)} features")
    
    print("Converting to Pandas for prediction...")
    df_pandas = df_features.select(feature_cols + ['monitoringSiteIdentifier', 'sampling_date', 'resultObservedValue']).toPandas()
    
    X = df_pandas[feature_cols].fillna(0)
    
    print("Generating predictions...")
    predictions = model.predict(X)
    
    df_pandas['predicted_value'] = predictions
    df_pandas['prediction_id'] = [str(uuid_lib.uuid4()) for _ in range(len(df_pandas))]
    df_pandas['model_version'] = model_version
    df_pandas['source'] = 'batch'
    df_pandas['created_at'] = datetime.now()
    
    if 'sampling_date' in df_pandas.columns:
        df_pandas['sampling_date'] = pd.to_datetime(df_pandas['sampling_date'], errors='coerce')
    
    df_pandas = df_pandas.rename(columns={
        'monitoringSiteIdentifier': 'monitoring_site_id',
        'sampling_date': 'timestamp',
        'resultObservedValue': 'actual_value'
    })
    
    df_pandas['date'] = df_pandas['timestamp'].dt.strftime('%Y-%m-%d') if 'timestamp' in df_pandas.columns else None
    
    df_pandas = df_pandas[[
        'prediction_id', 'monitoring_site_id', 'timestamp',
        'predicted_value', 'actual_value', 'model_version',
        'source', 'created_at', 'date'
    ]]
    
    # WORKAROUND FOR CLOUDPICKLE SERIALIZATION ISSUE:
    # Write pandas DataFrame directly to HDFS as Parquet using PyArrow,
    # then read it back with Spark. This completely avoids cloudpickle serialization.
    print("Writing predictions to temporary HDFS location...")
    
    # Parse HDFS URL for PyArrow
    hdfs_host = hdfs_namenode.split('://')[1].split(':')[0] if '://' in hdfs_namenode else 'namenode'
    hdfs_port = int(hdfs_namenode.split(':')[-1].split('/')[0]) if ':' in hdfs_namenode.split('://')[-1] else 8020
    
    # Create temporary HDFS directory
    temp_dir_name = f"predictions_{uuid_lib.uuid4().hex}"
    temp_hdfs_dir = f"/tmp/{temp_dir_name}"
    temp_hdfs_file = f"{temp_hdfs_dir}/part-0.parquet"
    temp_hdfs_uri = f"hdfs://{hdfs_host}:{hdfs_port}{temp_hdfs_dir}"
    
    hdfs_fs = fs.HadoopFileSystem(host=hdfs_host, port=hdfs_port)
    
    try:
        hdfs_fs.create_dir(temp_hdfs_dir)
    except Exception:
        pass 
    
    import pyarrow.parquet as pq
    
    for col in ['timestamp', 'created_at']:
        if col in df_pandas.columns:
            df_pandas[col] = pd.to_datetime(df_pandas[col]).astype('datetime64[us]')
    
    table = pa.Table.from_pandas(df_pandas)
    print(f"Writing to {temp_hdfs_file}...")
    
    with hdfs_fs.open_output_stream(temp_hdfs_file) as stream:
        pq.write_table(
            table,
            stream,
            coerce_timestamps='us',  
            use_deprecated_int96_timestamps=False  
        )
    
    file_info = hdfs_fs.get_file_info(temp_hdfs_file)
    if not file_info.is_file:
        raise FileNotFoundError(f"Failed to write file: {temp_hdfs_file}")
    
    print(f"Wrote {len(df_pandas)} rows to {temp_hdfs_uri}")
    print(f"File size: {file_info.size} bytes")
    
    print("Reading predictions from HDFS into Spark...")
    df_predictions = spark.read.parquet(temp_hdfs_uri)
    print(f"Created Spark DataFrame with {df_predictions.count()} rows")
    
    print(f"Writing predictions to HDFS: {predictions_hdfs_path}")
    df_predictions.write \
        .mode("overwrite") \
        .partitionBy("date", "model_version") \
        .parquet(predictions_hdfs_path)
    
    print(f"Writing predictions to PostgreSQL...")
    df_predictions.select(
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
    
    print("\nLoading metrics from HDFS...")
    metrics = load_metrics_from_hdfs(hdfs_namenode, metrics_path, model_version)
    if metrics:
        print("Saving metrics to PostgreSQL...")
        save_metrics_to_postgres(spark, metrics, postgres_url, postgres_user, postgres_password)
    else:
        print("Warning: Could not load metrics from HDFS. Metrics will not be saved to PostgreSQL.")
    
    print("Batch scoring complete!")
    print(f"Generated {df_predictions.count()} predictions")
    
    print("\nSample predictions:")
    df_predictions.select(
        'monitoring_site_id', 'timestamp', 'predicted_value', 
        'actual_value', 'model_version'
    ).show(10)
    
    try:
        hdfs_fs.delete_file(temp_hdfs_file)
        hdfs_fs.delete_dir(temp_hdfs_dir)
        print("Cleaned up temporary HDFS directory")
    except Exception as e:
        print(f"Warning: Could not clean up temp directory: {e}")
    
    spark.stop()


if __name__ == "__main__":
    main()
