"""Train an IsolationForest on the per-IP features and save it with joblib.

Unsupervised on purpose: honeypot data has no "attack / not attack" labels,
so the model can only flag IPs that behave unusually compared with the rest.
"""

from __future__ import annotations

from pathlib import Path

import joblib
import pandas as pd
from sklearn.ensemble import IsolationForest

from threatlake.ml.features import FEATURE_COLUMNS

# The share of IPs the model will call anomalous (a setting, not a measurement).
CONTAMINATION = 0.02
# Fixed seed, so the same data always gives the same alerts.
RANDOM_STATE = 42


def train_anomaly(ip_features: pd.DataFrame, model_path: str) -> IsolationForest:
    """Fit the model on every IP's features and save it to model_path."""
    model = IsolationForest(contamination=CONTAMINATION, random_state=RANDOM_STATE)
    model.fit(ip_features[FEATURE_COLUMNS])

    path = Path(model_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, path)
    return model
