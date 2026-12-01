"""Score silver events with the trained IsolationForest model, combine that
with the service-scan rule, and write the results to the ``ml_scores`` Delta
table.

COMBINED ANOMALY DETECTION: an event is flagged (``is_anomaly=True``) if
EITHER detector fires - see ``threatlake.ml.train_anomaly``'s docstring
for why a fixed-threshold rule runs alongside a budget-constrained model
instead of being replaced by it. The two are deliberately NOT merged into
one opaque score: ``alert_source`` records exactly which one(s) fired
(``"rule"``, ``"ml"``, or ``"both"``), so a flagged event's cause is
always attributable rather than hidden behind a single number.

FULL RECOMPUTE: every run scores ALL silver events and overwrites
``ml_scores``, like the gold tables. At a few thousand events this takes
seconds, and it means re-running can never create duplicate scores. (The
model is retrained each run anyway, so old scores would be stale.)
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import joblib
import pandas as pd
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from threatlake.common.config import Settings, get_settings
from threatlake.common.paths import gold_path, silver_path
from threatlake.ml.features import ANOMALY_FEATURE_NAMES, build_features, validate_feature_frame
from threatlake.ml.rules import service_scan_rule

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

__all__ = ["SCORES_SCHEMA", "ScoringResult", "score_silver_events", "write_scored_events"]

#: One row per scored event in the ``ml_scores`` gold table.
#: ``anomaly_score`` is IsolationForest's own decision_function output
#: (lower = more anomalous); ``alert_source`` attributes ``is_anomaly`` to
#: "rule", "ml", or "both" - see module docstring.
SCORES_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("scored_at", TimestampType(), False),
        StructField("anomaly_score", DoubleType(), False),
        StructField("is_anomaly", BooleanType(), False),
        StructField("alert_source", StringType(), True),
    ]
)


@dataclass(frozen=True)
class ScoringResult:
    """Outcome of one scoring run."""

    n_scored: int
    n_flagged: int

    def summary(self) -> str:
        return f"{self.n_scored} events scored, {self.n_flagged} flagged"


def score_silver_events(
    spark: SparkSession,
    settings: Settings | None = None,
    window_seconds: int = 60,
) -> tuple[DataFrame, ScoringResult]:
    """Score every silver event with the trained IsolationForest plus the
    service-scan rule.

    Returns the scored rows (conforming to :data:`SCORES_SCHEMA`) and a
    summary. Does not write anything - see :func:`write_scored_events`.
    """
    settings = settings or get_settings()

    model_path = Path(settings.ml.model_path).expanduser().resolve()
    if not model_path.is_file():
        raise FileNotFoundError(
            f"No trained model at {model_path} - run threatlake.ml.train_anomaly.train_anomaly "
            "first."
        )
    model = joblib.load(model_path)

    silver = spark.read.format("delta").load(silver_path("events", settings))
    feature_sdf = build_features(silver, window_seconds=window_seconds)
    validate_feature_frame(feature_sdf.columns, expected=ANOMALY_FEATURE_NAMES)

    pdf = feature_sdf.toPandas()
    scored_at = datetime.now(UTC)

    if pdf.empty:
        return spark.createDataFrame([], schema=SCORES_SCHEMA), ScoringResult(0, 0)

    features_only = pdf[list(ANOMALY_FEATURE_NAMES)]
    anomaly_score = model.decision_function(features_only)
    is_ml_anomaly = model.predict(features_only) == -1
    is_rule_anomaly = pdf["distinct_services_touched_by_src_ip_in_window"].map(service_scan_rule)

    alert_source = pd.Series(
        [
            "both" if ml and rule else "ml" if ml else "rule" if rule else None
            for ml, rule in zip(is_ml_anomaly, is_rule_anomaly, strict=True)
        ],
        index=pdf.index,
    )
    is_anomaly = is_ml_anomaly | is_rule_anomaly

    scored_pdf = pd.DataFrame(
        {
            "event_id": pdf["event_id"],
            "scored_at": scored_at,
            "anomaly_score": anomaly_score.astype(float),
            "is_anomaly": is_anomaly,
            "alert_source": alert_source,
        }
    )
    scored = spark.createDataFrame(scored_pdf, schema=SCORES_SCHEMA)

    result = ScoringResult(n_scored=len(pdf), n_flagged=int(is_anomaly.sum()))
    return scored, result


def write_scored_events(
    spark: SparkSession,
    settings: Settings | None = None,
    window_seconds: int = 60,
) -> ScoringResult:
    """Score every silver event and overwrite ``ml_scores`` with the results."""
    settings = settings or get_settings()
    scored, result = score_silver_events(spark, settings, window_seconds)
    scored.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        gold_path("ml_scores", settings)
    )
    return result
