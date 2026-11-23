"""Fit, evaluate, and persist the arrival-delay model."""

import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

if __package__:
    from .training_data import (
        FEATURE_COLUMNS,
        LABEL_COLUMN,
        _chronological_split_with_counts,
        prepare_training_rows,
    )
else:
    from training_data import (
        FEATURE_COLUMNS,
        LABEL_COLUMN,
        _chronological_split_with_counts,
        prepare_training_rows,
    )


def evaluate(model: PipelineModel, test: DataFrame) -> dict[str, float]:
    predictions = model.transform(test)
    metrics = predictions.agg(
        F.avg(F.abs(F.col(LABEL_COLUMN) - F.col("prediction"))).alias("model_mae_seconds"),
        F.sqrt(
            F.avg(F.pow(F.col(LABEL_COLUMN) - F.col("prediction"), 2))
        ).alias("model_rmse_seconds"),
        F.avg(F.abs(F.col(LABEL_COLUMN))).alias("eta_baseline_mae_seconds"),
    ).first()
    return {key: float(metrics[key]) for key in metrics.asDict()}


def train(source: DataFrame, output_path: Path) -> dict[str, object]:
    if output_path.exists():
        raise FileExistsError(f"Output directory already exists: {output_path}")

    prepared, dropped_rows = prepare_training_rows(source)
    prepared.persist()
    try:
        train_rows, test_rows, train_count, test_count = (
            _chronological_split_with_counts(prepared)
        )

        pipeline = Pipeline(
            stages=[
                VectorAssembler(
                    inputCols=list(FEATURE_COLUMNS),
                    outputCol="features",
                    handleInvalid="error",
                ),
                LinearRegression(
                    featuresCol="features",
                    labelCol=LABEL_COLUMN,
                    predictionCol="prediction",
                ),
            ]
        )
        model = pipeline.fit(train_rows)
        metrics = evaluate(model, test_rows)

        output_path.mkdir(parents=True)
        model.write().save(str(output_path / "model"))
        summary: dict[str, object] = {
            "model_type": "pyspark.ml.regression.LinearRegression",
            "features": list(FEATURE_COLUMNS),
            "label": LABEL_COLUMN,
            "split": "chronological 80/20 by snapshot_time_epoch",
            "training_rows": train_count,
            "test_rows": test_count,
            "dropped_rows": dropped_rows,
            "metrics": metrics,
            "trained_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        with (output_path / "metrics.json").open("w", encoding="utf-8") as file:
            json.dump(summary, file, indent=2)
            file.write("\n")
        return summary
    finally:
        prepared.unpersist()
