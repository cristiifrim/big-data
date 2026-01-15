#!/usr/bin/env python3
"""
ML Training Pipeline for Groundwater Quality Prediction.
"""

import os
import sys
import json
import joblib
from datetime import datetime
from pathlib import Path
import pandas as pd
import numpy as np
from sklearn.model_selection import train_test_split, KFold, cross_val_score
from sklearn.ensemble import RandomForestRegressor
from sklearn.preprocessing import LabelEncoder
from sklearn.metrics import r2_score, mean_squared_error, mean_absolute_error
from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
import pyarrow.fs as fs


def read_features_from_hdfs(hdfs_url: str, features_path: str):
    """Read feature Parquet files from HDFS using pyarrow."""
    if hdfs_url.startswith('hdfs://'):
        hdfs_url = hdfs_url[7:]  
    
    host_port = hdfs_url.split('/')[0]
    if ':' in host_port:
        host, port = host_port.split(':')
        port = int(port)
    else:
        host = host_port
        port = 8020  
    
    if features_path.startswith('hdfs://'):
        path_parts = features_path.split('/', 3)
        if len(path_parts) >= 4:
            hdfs_path = '/' + path_parts[3]  
        else:
            hdfs_path = features_path
    else:
        hdfs_path = features_path
    
    hdfs = fs.HadoopFileSystem(host=host, port=port)
    
    print(f"Reading features from HDFS: {hdfs_path}")
    import pyarrow.parquet as pq
    
    parquet_files = []
    
    try:
        selector = fs.FileSelector(hdfs_path, recursive=True)
        file_infos = hdfs.get_file_info(selector)
        
        if isinstance(file_infos, list):
            for file_info in file_infos:
                # FileInfo has .type and .path attributes
                if file_info.type == fs.FileType.File and file_info.path.endswith('.parquet'):
                    parquet_files.append(file_info.path)
        elif hasattr(file_infos, 'type'):
            if file_infos.type == fs.FileType.File and file_infos.path.endswith('.parquet'):
                parquet_files.append(file_infos.path)
    except Exception as e:
        print(f"Error listing files: {e}")
        try:
            file_info = hdfs.get_file_info(hdfs_path)
            if file_info.type == fs.FileType.File and hdfs_path.endswith('.parquet'):
                parquet_files = [hdfs_path]
        except Exception as e2:
            print(f"Fallback also failed: {e2}")
    
    if not parquet_files:
        print(f"Error: No Parquet files found in {features_path}")
        sys.exit(1)
    
    print(f"Found {len(parquet_files)} Parquet file(s)")
    
    df_list = []
    for file_path in parquet_files:
        try:
            with hdfs.open_input_file(file_path) as f:
                df_list.append(pq.read_table(f).to_pandas())
        except Exception as e:
            print(f"Warning: Could not read {file_path}: {e}")
            continue
    
    df = pd.concat(df_list, ignore_index=True)
    
    return df


def save_to_hdfs(hdfs_url: str, local_path: str, hdfs_path: str):
    """Save file to HDFS."""
    if hdfs_url.startswith('hdfs://'):
        hdfs_url = hdfs_url[7:]
    
    host_port = hdfs_url.split('/')[0]
    if ':' in host_port:
        host, port = host_port.split(':')
        port = int(port)
    else:
        host = host_port
        port = 8020  
    
    if hdfs_path.startswith('hdfs://'):
        path_parts = hdfs_path.split('/', 3)
        if len(path_parts) >= 4:
            hdfs_file_path = '/' + path_parts[3] 
        else:
            hdfs_file_path = hdfs_path
    else:
        hdfs_file_path = hdfs_path
    
    hdfs = fs.HadoopFileSystem(host=host, port=port)
    
    hdfs_dir = os.path.dirname(hdfs_file_path)
    try:
        hdfs.get_file_info(hdfs_dir)
    except (FileNotFoundError, OSError):
        try:
            hdfs.create_dir(hdfs_dir, recursive=True)
        except Exception as e:
            print(f"Note: Could not create directory {hdfs_dir}: {e}")
    
    with open(local_path, 'rb') as local_f:
        with hdfs.open_output_stream(hdfs_file_path) as hdfs_f:
            hdfs_f.write(local_f.read())
    
    print(f"Saved to HDFS: {hdfs_file_path}")


def main():
    hdfs_namenode = os.getenv('HDFS_NAMENODE', 'hdfs://namenode:8020')
    features_path = os.getenv('FEATURES_PATH', f'{hdfs_namenode}/data/features/')
    models_path = os.getenv('MODELS_PATH', f'{hdfs_namenode}/models/')
    metrics_path = os.getenv('METRICS_PATH', f'{hdfs_namenode}/data/metrics/')
    
    model_version = os.getenv('MODEL_VERSION', f'rf_groundwater_v{datetime.now().strftime("%Y%m%d_%H%M%S")}')
    
    print("=" * 60)
    print("ML Training Pipeline - Groundwater Quality Prediction")
    print("=" * 60)
    print(f"HDFS Namenode: {hdfs_namenode}")
    print(f"Features Path: {features_path}")
    print(f"Model Version: {model_version}")
    print("=" * 60)
    
    try:
        df = read_features_from_hdfs(hdfs_namenode, features_path)
        print(f"\nLoaded {len(df)} samples with {len(df.columns)} columns")
    except Exception as e:
        print(f"Error reading from HDFS: {e}")
        sys.exit(1)
    
    target_col = 'resultObservedValue'
    exclude_cols = [
        target_col,
        'monitoringSiteIdentifier',
        'monitoringSiteIdentifierScheme',
        'parameterWaterBodyCategory',
        'observedPropertyDeterminandCode',
        'resultUom',
        'phenomenonTimeSamplingDate',
        'metadata_versionId',
        'UID',
        'sampling_date',
        'year',
        'month'
    ]
    
    feature_cols = [c for c in df.columns if c not in exclude_cols]
    
    if target_col not in df.columns:
        print(f"Error: Target column '{target_col}' not found")
        print(f"Available columns: {df.columns.tolist()}")
        sys.exit(1)
    
    X = df[feature_cols].copy()
    y = df[target_col].copy()
    
    X = X.fillna(0)
    y = y.fillna(y.median())
    
    print(f"\nFeatures: {len(feature_cols)}")
    print(f"Feature columns: {feature_cols}")
    print(f"Target: {target_col}")
    print(f"Target stats: mean={y.mean():.2f}, std={y.std():.2f}, min={y.min():.2f}, max={y.max():.2f}")
    
    print("\n" + "=" * 60)
    print("Splitting data (BEFORE encoding to prevent data leakage)")
    print("=" * 60)
    
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=21, shuffle=True
    )
    
    print(f"Train set: {len(X_train)} samples")
    print(f"Test set: {len(X_test)} samples")
    
    categorical_cols = [c for c in feature_cols if c.endswith('_encoded') or X_train[c].dtype == 'object']
    
    encoders = {}
    if categorical_cols:
        print(f"\nEncoding categorical columns: {categorical_cols}")
        for col_name in categorical_cols:
            if X_train[col_name].dtype == 'object':
                le = LabelEncoder()
                X_train[col_name + '_encoded'] = le.fit_transform(X_train[col_name].astype(str))
                X_test[col_name + '_encoded'] = le.transform(X_test[col_name].astype(str))
                encoders[col_name] = le
                X_train = X_train.drop(columns=[col_name])
                X_test = X_test.drop(columns=[col_name])
    
    feature_cols = [c for c in X_train.columns if c != target_col]
    
    print(f"Final feature columns: {len(feature_cols)}")
    
    print("\n" + "=" * 60)
    print("Training RandomForest (no scaling needed for tree models)")
    print("=" * 60)
    
    rf = RandomForestRegressor(
        n_estimators=100,
        max_depth=9,
        criterion='squared_error',
        random_state=42,
        n_jobs=-1
    )
    
    print("Fitting model...")
    rf.fit(X_train, y_train)
    
    train_pred = rf.predict(X_train)
    test_pred = rf.predict(X_test)
    
    train_r2 = r2_score(y_train, train_pred)
    test_r2 = r2_score(y_test, test_pred)
    train_rmse = np.sqrt(mean_squared_error(y_train, train_pred))
    test_rmse = np.sqrt(mean_squared_error(y_test, test_pred))
    train_mae = mean_absolute_error(y_train, train_pred)
    test_mae = mean_absolute_error(y_test, test_pred)
    
    print(f"\nTraining R²: {train_r2:.4f}")
    print(f"Test R²: {test_r2:.4f}")
    print(f"Training RMSE: {train_rmse:.4f}")
    print(f"Test RMSE: {test_rmse:.4f}")
    print(f"Training MAE: {train_mae:.4f}")
    print(f"Test MAE: {test_mae:.4f}")
    
    print("\nPerforming 10-fold cross-validation...")
    kfold = KFold(n_splits=10, shuffle=True, random_state=42)
    cv_scores = cross_val_score(rf, X_train, y_train, cv=kfold, scoring='r2')
    cv_mean = cv_scores.mean()
    cv_std = cv_scores.std()
    
    print(f"CV R² Mean: {cv_mean:.4f} (±{cv_std:.4f})")
    
    feature_importance = dict(zip(feature_cols, rf.feature_importances_))
    top_features = sorted(feature_importance.items(), key=lambda x: x[1], reverse=True)[:10]
    print("\nTop 10 Feature Importances:")
    for feat, imp in top_features:
        print(f"  {feat}: {imp:.4f}")
    
    print("\n" + "=" * 60)
    print("Saving artifacts to HDFS")
    print("=" * 60)
    
    temp_dir = Path('/tmp/ml_artifacts')
    temp_dir.mkdir(exist_ok=True)
    
    model_file = temp_dir / f'{model_version}.pkl'
    joblib.dump(rf, model_file)
    print(f"Saved model: {model_file}")
    save_to_hdfs(hdfs_namenode, str(model_file), f'{models_path}/{model_version}.pkl')
    
    metadata = {
        'model_version': model_version,
        'training_date': datetime.now().isoformat(),
        'hyperparameters': {
            'n_estimators': rf.n_estimators,
            'max_depth': rf.max_depth,
            'criterion': rf.criterion,
            'random_state': rf.random_state
        },
        'feature_list': feature_cols,
        'num_features': len(feature_cols),
        'num_samples_train': len(X_train),
        'num_samples_test': len(X_test),
        'encoders': {k: 'LabelEncoder' for k in encoders.keys()}
    }
    
    metadata_file = temp_dir / f'{model_version}_metadata.json'
    with open(metadata_file, 'w') as f:
        json.dump(metadata, f, indent=2)
    print(f"Saved metadata: {metadata_file}")
    save_to_hdfs(hdfs_namenode, str(metadata_file), f'{models_path}/{model_version}_metadata.json')
    
    metrics = {
        'model_id': model_version,
        'training_date': datetime.now().isoformat(),
        'r2_score': float(test_r2),
        'rmse': float(test_rmse),
        'mae': float(test_mae),
        'train_r2': float(train_r2),
        'train_rmse': float(train_rmse),
        'train_mae': float(train_mae),
        'cross_val_mean': float(cv_mean),
        'cross_val_std': float(cv_std),
        'feature_importance': {k: float(v) for k, v in feature_importance.items()},
        'hyperparameters': metadata['hyperparameters'],
        'num_features': len(feature_cols),
        'num_samples_train': len(X_train),
        'num_samples_test': len(X_test)
    }
    
    metrics_file = temp_dir / f'{model_version}_metrics.json'
    with open(metrics_file, 'w') as f:
        json.dump(metrics, f, indent=2)
    print(f"Saved metrics: {metrics_file}")
    save_to_hdfs(hdfs_namenode, str(metrics_file), f'{metrics_path}/{model_version}_metrics.json')
    
    import shutil
    shutil.rmtree(temp_dir)
    
    print("\n" + "=" * 60)
    print("Training complete!")
    print("=" * 60)
    print(f"Model: {models_path}/{model_version}.pkl")
    print(f"Metadata: {models_path}/{model_version}_metadata.json")
    print(f"Metrics: {metrics_path}/{model_version}_metrics.json")


if __name__ == '__main__':
    main()
