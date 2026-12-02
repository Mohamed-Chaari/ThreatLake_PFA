"""Run both detectors on the per-IP features and write the gold `alerts` table:
one row per flagged IP, with alert_source saying which detector fired."""

from __future__ import annotations

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.types import BooleanType, DoubleType, LongType, StringType, StructField, StructType
from sklearn.ensemble import IsolationForest

from threatlake.common.config import Settings, get_settings
from threatlake.enrichment.reputation import add_known_bad
from threatlake.common.paths import silver_path
from threatlake.ml.features import FEATURE_COLUMNS, build_ip_features
from threatlake.ml.rules import service_scan_rule
from threatlake.ml.train_anomaly import train_anomaly
from threatlake.transform.gold.writer import write_gold_table

ALERTS_SCHEMA = StructType(
    [
        StructField("src_ip", StringType()),
        StructField("total_events", LongType()),
        StructField("distinct_services", LongType()),
        StructField("distinct_sessions", LongType()),
        StructField("active_hours", LongType()),
        StructField("connect_ratio", DoubleType()),
        StructField("anomaly_score", DoubleType()),
        StructField("alert_source", StringType()),
        StructField("known_bad", BooleanType()),  # on HoneyDB's bad-hosts list (null: list unavailable)
    ]
)


def alert_source(flagged_by_ml: bool, flagged_by_rule: bool) -> str | None:
    """'both', 'ml', 'rule', or None when neither detector fired."""
    if flagged_by_ml and flagged_by_rule:
        return "both"
    if flagged_by_ml:
        return "ml"
    if flagged_by_rule:
        return "rule"
    return None


def detect_alerts(ip_features: pd.DataFrame, model: IsolationForest) -> pd.DataFrame:
    """Score every IP with both detectors and keep only the flagged ones."""
    features = ip_features[FEATURE_COLUMNS]
    flagged_by_ml = model.predict(features) == -1  # sklearn marks anomalies as -1
    flagged_by_rule = ip_features["distinct_services"].map(service_scan_rule)

    scored = ip_features.assign(
        anomaly_score=model.decision_function(features),  # lower = more unusual
        alert_source=[alert_source(ml, rule) for ml, rule in zip(flagged_by_ml, flagged_by_rule)],
    )
    alerts = scored[scored["alert_source"].notna()]
    return alerts[ALERTS_SCHEMA.fieldNames()].sort_values("anomaly_score")


def run_detection(
    spark: SparkSession, bad_hosts: list[dict] | None = None, settings: Settings | None = None
) -> pd.DataFrame:
    """Silver -> per-IP features -> train + detect -> overwrite gold `alerts`."""
    settings = settings or get_settings()
    silver = spark.read.format("delta").load(silver_path("events", settings))
    # IsolationForest samples rows by position: a fixed row order (plus the
    # fixed seed) makes every run on the same data give the same scores.
    ip_features = add_known_bad(build_ip_features(silver), spark, bad_hosts)
    ip_features = ip_features.toPandas().sort_values("src_ip", ignore_index=True)

    model = train_anomaly(ip_features, settings.ml.model_path)
    alerts = detect_alerts(ip_features, model)

    write_gold_table(spark.createDataFrame(alerts, schema=ALERTS_SCHEMA), "alerts", settings)
    return alerts
