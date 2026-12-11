"""Test for the model features."""

import unittest

import pandas as pd

from model_features import MODEL_FEATURE_COLUMNS, build_model_features


class ModelFeaturesTests(unittest.TestCase):
    def test_features_are_ok(self) -> None:
        rows = pd.DataFrame({
            "snapshot_time_epoch": [1700000000],  # 00:13 in Bucharest
            "route_id": ["10"],
            "next_stop_id": ["100"],
            "eta": [1700000600],
            "stops_left": [3],
            "velocity": [0],
        })

        features = build_model_features(rows)

        self.assertEqual(list(features.columns), list(MODEL_FEATURE_COLUMNS))
        row = features.iloc[0]
        self.assertEqual(row["seconds_to_eta"], 600)
        self.assertEqual(row["seconds_per_stop"], 200)
        self.assertEqual(row["zero_speed"], 1)
        self.assertEqual(row["period_night"], 1)
        self.assertEqual(row["period_morning"], 0)


if __name__ == "__main__":
    unittest.main()
