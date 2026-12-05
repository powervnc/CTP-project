"""Fit and persist the model, train through the 80th-percentile time. The rest is for testing"""

import json # in order to save in metrics.json
from datetime import datetime, timezone # record when the model was trained
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import DataFrame
from pyspark.sql import functions as F #sql operations (ex:average)

if __package__:
    from .training_data import (
        FEATURE_COLUMNS, # input features
        LABEL_COLUMN, #column with expected answer
        _chronological_split_with_counts, # split : new and old observations
        prepare_training_rows,
    )
else:
    from training_data import (
        FEATURE_COLUMNS,
        LABEL_COLUMN,
        _chronological_split_with_counts,
        prepare_training_rows,
    )


def load_model(
    output_path: Path = Path("data/models/arrival-eta-error-current"),
) -> PipelineModel:
    model_path = output_path / "model"
    if not model_path.is_dir():
        raise FileNotFoundError(f"No saved ETA correction model found at {model_path}")
    return PipelineModel.load(str(model_path))


def evaluate(model: PipelineModel, test: DataFrame) -> dict[str, float]:
    predictions = model.transform(test)
    metrics = predictions.agg(
        F.avg(F.abs(F.col(LABEL_COLUMN) - F.col("prediction"))).alias("model_mae_seconds"), # MAE
        F.sqrt(
            F.avg(F.pow(F.col(LABEL_COLUMN) - F.col("prediction"), 2))
        ).alias("model_rmse_seconds"),
        F.avg(F.abs(F.col(LABEL_COLUMN))).alias("eta_baseline_mae_seconds"),
    ).first() # extract the data row containig the metrics from the dataframe
    return {key: float(metrics[key]) for key in metrics.asDict()}


def train(source: DataFrame, output_path: Path) -> dict[str, object]:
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

        output_path.mkdir(parents=True, exist_ok=True)
        model.write().overwrite().save(str(output_path / "model"))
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
        regression = model.stages[-1] # should be changed once we increase the complexity of the model 
        model_parameters = {
            "coefficients": dict(zip(FEATURE_COLUMNS, map(float, regression.coefficients), strict=True)),
            "intercept": float(regression.intercept),
            "trained_at_utc": summary["trained_at_utc"],
        }
        with TemporaryDirectory(dir=output_path) as temporary_directory:
            staged_model = Path(temporary_directory) / "model.json"
            staged_model.write_text(json.dumps(model_parameters, allow_nan=False) + "\n", encoding="utf-8")
            staged_model.replace(output_path / "model.json")
        return summary
    finally:
        prepared.unpersist()
