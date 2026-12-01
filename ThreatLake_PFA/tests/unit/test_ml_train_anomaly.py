"""ml.train_anomaly: fits IsolationForest and saves it with joblib."""

import joblib
import pandas as pd
from sklearn.ensemble import IsolationForest

from threatlake.ml.train_anomaly import train_anomaly


def test_train_anomaly_saves_a_usable_model(tmp_path):
    ip_features = pd.DataFrame(
        {"src_ip": [f"10.0.0.{i}" for i in range(20)], "total_events": range(20), "distinct_services": [1] * 20}
    )
    model_path = tmp_path / "models" / "model.joblib"

    model = train_anomaly(ip_features, str(model_path))

    assert isinstance(joblib.load(model_path), IsolationForest)
    assert len(model.predict(ip_features[["total_events", "distinct_services"]])) == 20
