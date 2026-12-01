"""GET /alerts - rows of the gold alerts table, most anomalous first."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from threatlake.api._tables import read_gold_table
from threatlake.api.deps import get_settings_dep, get_spark_dep
from threatlake.api.schemas import AlertItem, AlertsResponse
from threatlake.common.config import Settings

router = APIRouter()


@router.get("/alerts", response_model=AlertsResponse)
def list_alerts(
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    spark: SparkSession = Depends(get_spark_dep),
    settings: Settings = Depends(get_settings_dep),
) -> AlertsResponse:
    alerts = read_gold_table(spark, "alerts", settings)
    if alerts is None:
        return AlertsResponse(total=0, limit=limit, offset=offset, items=[])
    alerts = alerts.orderBy(F.col("anomaly_score").asc())
    page = alerts.offset(offset).limit(limit).collect()
    return AlertsResponse(
        total=alerts.count(), limit=limit, offset=offset, items=[AlertItem(**r.asDict()) for r in page]
    )
