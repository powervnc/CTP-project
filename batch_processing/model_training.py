"""Fit and persist the selected Random Forest using a chronological 80/20 split."""

import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from pyspark.sql import DataFrame

if __package__:
    from .training_data import (
        LABEL_COLUMN,
        _chronological_split_with_counts,
        prepare_training_rows,
    )
    from .model_features import (
        CATEGORICAL_FEATURE_COLUMNS,
        MODEL_FEATURE_COLUMNS,
        MODEL_INPUT_COLUMNS,
        NUMERIC_FEATURE_COLUMNS,
        build_model_features,
    )
else:
    from training_data import (
        LABEL_COLUMN,
        _chronological_split_with_counts,
        prepare_training_rows,
    )
    from model_features import (
        CATEGORICAL_FEATURE_COLUMNS,
        MODEL_FEATURE_COLUMNS,
        MODEL_INPUT_COLUMNS,
        NUMERIC_FEATURE_COLUMNS,
        build_model_features,
    )


def load_model(
    output_path: Path = Path("data/models/arrival-eta-error-current"),
) -> Pipeline:
    model_path = output_path / "model.joblib"
    if not model_path.is_dir():
        if not model_path.is_file():
            raise FileNotFoundError(f"No saved ETA correction model found at {model_path}")
    return joblib.load(model_path)


def _to_model_data(data: DataFrame) -> tuple[pd.DataFrame, pd.Series]:
    pandas_data = data.select(*MODEL_INPUT_COLUMNS, LABEL_COLUMN).toPandas()
    features = build_model_features(pandas_data)
    labels = pd.to_numeric(pandas_data[LABEL_COLUMN], errors="raise").astype(float)
    if labels.isna().any() or not np.isfinite(labels.to_numpy()).all():
        raise ValueError("Training labels contain missing or non-finite values")
    return features, labels


def evaluate(
    model: Pipeline, features: pd.DataFrame, labels: pd.Series
) -> dict[str, float]:
    predictions = model.predict(features)
    return {
        "model_mae_seconds": float(mean_absolute_error(labels, predictions)),
        "model_rmse_seconds": float(np.sqrt(mean_squared_error(labels, predictions))),
        "eta_baseline_mae_seconds": float(np.abs(labels.to_numpy()).mean()),
    }


def train(source: DataFrame, output_path: Path) -> dict[str, object]:
    prepared, dropped_rows = prepare_training_rows(source)
    prepared.persist()
    try:
        train_rows, test_rows, train_count, test_count = (
            _chronological_split_with_counts(prepared)
        )

        train_features, train_labels = _to_model_data(train_rows)
        test_features, test_labels = _to_model_data(test_rows)
        model = Pipeline(
            steps=[
                (
                    "preprocessing",
                    ColumnTransformer(
                        [
                            (
                                "numeric",
                                StandardScaler(),
                                list(NUMERIC_FEATURE_COLUMNS),
                            ),
                            (
                                "categorical",
                                OneHotEncoder(
                                    handle_unknown="ignore", sparse_output=False
                                ),
                                list(CATEGORICAL_FEATURE_COLUMNS),
                            ),
                        ]
                    ),
                ),
                (
                    "regressor",
                    RandomForestRegressor(
                        n_estimators=250,
                        min_samples_leaf=5,
                        random_state=42,
                        n_jobs=-1,
                    ),
                ),
            ]
        )
        model.fit(train_features, train_labels)
        metrics = evaluate(model, test_features, test_labels)

        output_path.mkdir(parents=True, exist_ok=True)
        summary: dict[str, object] = {
            "model_type": "sklearn.ensemble.RandomForestRegressor",
            "features": list(MODEL_FEATURE_COLUMNS),
            "model_parameters": {
                "n_estimators": 250,
                "min_samples_leaf": 5,
                "random_state": 42,
                "n_jobs": -1,
            },
            "label": LABEL_COLUMN,
            "split": "chronological 80/20 by snapshot_time_epoch",
            "training_rows": train_count,
            "test_rows": test_count,
            "dropped_rows": dropped_rows,
            "metrics": metrics,
            "trained_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        with TemporaryDirectory(dir=output_path) as temporary_directory:
            staged_model = Path(temporary_directory) / "model.joblib"
            joblib.dump(model, staged_model)
            staged_model.replace(output_path / "model.joblib")
        with (output_path / "metrics.json").open("w", encoding="utf-8") as file:
            json.dump(summary, file, indent=2)
            file.write("\n")
        return summary
    finally:
        prepared.unpersist()
