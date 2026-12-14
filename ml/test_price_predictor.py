import unittest

from price_predictor import BASELINE, LIGHTGBM_FEATURES, predict_price


class PricePredictorTest(unittest.TestCase):
    def setUp(self):
        self.payload = {"timestamp_utc": "2017-01-01T00:00:00Z", BASELINE: 50}

    def test_spark_model_uses_medians_weights_and_thresholds(self):
        model = {
            "schema_version": 5,
            "features": list(LIGHTGBM_FEATURES),
            "medians": [0.0, 10.0] + [0.0] * (len(LIGHTGBM_FEATURES) - 2),
            "trees": [[1, 10.0, -4.0, 8.0], 2.0],
            "tree_weights": [0.5, 0.25],
        }
        self.assertEqual(predict_price(self.payload, model), 48.5)
        self.payload["generation_mw"] = 11
        self.assertEqual(predict_price(self.payload, model), 54.5)

    def test_lightgbm_model_remains_compatible(self):
        model = {
            "schema_version": 4,
            "features": list(LIGHTGBM_FEATURES),
            "components": [{"trees": [[1, 10, True, 4, 8]]}, {"trees": [56]}],
        }
        self.assertEqual(predict_price(self.payload, model), 55)

    def test_missing_baseline_and_invalid_contract_are_rejected(self):
        model = {
            "schema_version": 5,
            "features": list(LIGHTGBM_FEATURES),
            "medians": [0.0] * len(LIGHTGBM_FEATURES),
            "trees": [0.0],
            "tree_weights": [1.0],
        }
        with self.assertRaises(ValueError):
            predict_price({"timestamp_utc": self.payload["timestamp_utc"]}, model)
        model["features"] = []
        with self.assertRaises(ValueError):
            predict_price(self.payload, model)

    def test_incomplete_spark_model_is_rejected(self):
        model = {
            "schema_version": 5,
            "features": list(LIGHTGBM_FEATURES),
            "medians": [0.0] * len(LIGHTGBM_FEATURES),
            "trees": [1.0, 2.0],
            "tree_weights": [1.0],
        }
        with self.assertRaises(ValueError):
            predict_price(self.payload, model)


if __name__ == "__main__":
    unittest.main()
