CREATE TABLE IF NOT EXISTS predictions (
    id SERIAL PRIMARY KEY,
    prediction_id VARCHAR(255) UNIQUE NOT NULL,
    monitoring_site_id VARCHAR(255) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    predicted_value DOUBLE PRECISION NOT NULL,
    actual_value DOUBLE PRECISION,
    model_version VARCHAR(100) NOT NULL,
    confidence DOUBLE PRECISION,
    source VARCHAR(50) NOT NULL CHECK (source IN ('batch', 'streaming')),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_predictions_site_timestamp ON predictions(monitoring_site_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_predictions_model_version ON predictions(model_version);
CREATE INDEX IF NOT EXISTS idx_predictions_timestamp ON predictions(timestamp);
CREATE INDEX IF NOT EXISTS idx_predictions_source ON predictions(source);

CREATE TABLE IF NOT EXISTS model_metrics (
    id SERIAL PRIMARY KEY,
    model_id VARCHAR(255) UNIQUE NOT NULL,
    training_date TIMESTAMP NOT NULL,
    r2_score DOUBLE PRECISION NOT NULL,
    rmse DOUBLE PRECISION NOT NULL,
    mae DOUBLE PRECISION NOT NULL,
    train_r2 DOUBLE PRECISION,
    train_rmse DOUBLE PRECISION,
    train_mae DOUBLE PRECISION,
    cross_val_mean DOUBLE PRECISION,
    cross_val_std DOUBLE PRECISION,
    feature_importance JSONB,
    hyperparameters JSONB,
    num_features INTEGER,
    num_samples_train INTEGER,
    num_samples_test INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_model_metrics_training_date ON model_metrics(training_date);
CREATE INDEX IF NOT EXISTS idx_model_metrics_model_id ON model_metrics(model_id);

CREATE TABLE IF NOT EXISTS monitoring_sites (
    id SERIAL PRIMARY KEY,
    site_identifier VARCHAR(255) UNIQUE NOT NULL,
    site_scheme VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_monitoring_sites_identifier ON monitoring_sites(site_identifier);


COMMENT ON TABLE predictions IS 'Stores ML model predictions for groundwater quality measurements';
COMMENT ON TABLE model_metrics IS 'Stores training and evaluation metrics for ML models';
COMMENT ON TABLE monitoring_sites IS 'Stores metadata about monitoring sites';

COMMENT ON COLUMN predictions.prediction_id IS 'Unique identifier for the prediction (UUID)';
COMMENT ON COLUMN predictions.source IS 'Source of prediction: batch or streaming';
COMMENT ON COLUMN model_metrics.feature_importance IS 'JSON object with feature importance scores';
COMMENT ON COLUMN model_metrics.hyperparameters IS 'JSON object with model hyperparameters';
