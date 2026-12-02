"""ml.train_anomaly: fits IsolationForest on every feature and saves it with joblib."""

import joblib
import pandas as pd
from sklearn.ensemble import IsolationForest

from threatlake.ml.features import FEATURE_COLUMNS
from threatlake.ml.train_anomaly import train_anomaly


def test_train_anomaly_saves_a_usable_model(tmp_path):
    ip_features = pd.DataFrame({column: [float(i) for i in range(20)] for column in FEATURE_COLUMNS})
    model_path = tmp_path / "models" / "model.joblib"

    model = train_anomaly(ip_features, str(model_path))

    assert isinstance(joblib.load(model_path), IsolationForest)
    assert model.n_features_in_ == len(FEATURE_COLUMNS)
    assert len(model.predict(ip_features[FEATURE_COLUMNS])) == 20
