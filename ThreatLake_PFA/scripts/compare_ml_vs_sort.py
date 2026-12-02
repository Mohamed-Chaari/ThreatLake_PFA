#!/usr/bin/env python3
"""Does IsolationForest find something a plain sort by event count would not?

Two comparisons, using the model saved by the last pipeline run:
  1. the top 7 IPs by IsolationForest (lowest anomaly score) vs the top 7 by total_events
  2. the same at the size of the real alert list (every IP the model flags)
For each, it prints the IPs only one list contains, with their feature values.

Usage (after scripts/run_pipeline.py): python scripts/compare_ml_vs_sort.py
"""

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "src"))

import joblib  # noqa: E402
import pandas as pd  # noqa: E402

from threatlake.common.config import get_settings  # noqa: E402
from threatlake.common.paths import silver_path  # noqa: E402
from threatlake.common.spark import get_spark, stop_spark  # noqa: E402
from threatlake.ml.features import FEATURE_COLUMNS, build_ip_features  # noqa: E402

COLUMNS = ["src_ip", *FEATURE_COLUMNS, "anomaly_score"]


def compare(ip_features: pd.DataFrame, n: int, show_lists: bool) -> None:
    """Top n by the model vs top n by volume, and the IPs that differ."""
    top_ml = ip_features.nsmallest(n, "anomaly_score")
    top_sort = ip_features.nlargest(n, "total_events")
    only_ml = top_ml[~top_ml["src_ip"].isin(top_sort["src_ip"])]
    only_sort = top_sort[~top_sort["src_ip"].isin(top_ml["src_ip"])]

    print(f"\n=== Top {n}: IsolationForest vs total_events -> {n - len(only_ml)} of {n} IPs shared ===")
    if show_lists:
        print("By IsolationForest (most unusual first):\n" + top_ml[COLUMNS].to_string(index=False))
        print("By total_events:\n" + top_sort[COLUMNS].to_string(index=False))
    if only_ml.empty:
        print("Same IPs: at this size the most unusual IPs are simply the busiest ones.")
        return
    print("Only flagged by IsolationForest:\n" + only_ml[COLUMNS].to_string(index=False))
    print("Only in the busiest list:\n" + only_sort[COLUMNS].to_string(index=False))


def main() -> None:
    spark = get_spark()
    silver = spark.read.format("delta").load(silver_path("events"))
    ip_features = build_ip_features(silver).toPandas().sort_values("src_ip", ignore_index=True)
    stop_spark()

    model = joblib.load(get_settings().ml.model_path)
    ip_features["anomaly_score"] = model.decision_function(ip_features[FEATURE_COLUMNS])
    flagged = int((model.predict(ip_features[FEATURE_COLUMNS]) == -1).sum())

    compare(ip_features, 7, show_lists=True)
    compare(ip_features, flagged, show_lists=False)


if __name__ == "__main__":
    main()
