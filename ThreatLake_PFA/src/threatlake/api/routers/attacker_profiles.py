"""GET /attacker_profiles (paginated), busiest attackers first.

Reads the gold attacker_profiles table built by run_pipeline.py, so
results are as fresh as the last pipeline run.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from fastapi import APIRouter, Depends, Query
from pyspark.sql import functions as F

from threatlake.api._tables import read_gold_table
from threatlake.api.deps import get_settings_dep, get_spark_dep
from threatlake.api.schemas import AttackerProfile, AttackerProfilesResponse

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, Row, SparkSession

    from threatlake.common.config import Settings

__all__ = ["router"]

router = APIRouter()

_DEFAULT_LIMIT = 50
_MAX_LIMIT = 500

_PROFILE_COLUMNS = (
    "src_ip",
    "first_seen",
    "last_seen",
    "total_events",
    "distinct_ports_hit",
    "distinct_honeypots_hit",
    "top_credentials_tried",
    "attack_categories",
)


def _select_profile_columns(df: DataFrame) -> DataFrame:
    """_PROFILE_COLUMNS plus lat/lon, flattened out of the gold table's
    `geo` struct - see threatlake.api.schemas.AttackerProfile for why only
    those two geo fields are surfaced here.
    """
    return df.select(
        *_PROFILE_COLUMNS,
        F.col("geo.latitude").alias("latitude"),
        F.col("geo.longitude").alias("longitude"),
    )


def _profile_from_row(row: Row) -> AttackerProfile:
    data: dict[str, Any] = row.asDict(recursive=True)
    return AttackerProfile(**data)


@router.get("/attacker_profiles", response_model=AttackerProfilesResponse)
def list_attacker_profiles(
    limit: int = Query(default=_DEFAULT_LIMIT, ge=1, le=_MAX_LIMIT),
    offset: int = Query(default=0, ge=0),
    spark: SparkSession = Depends(get_spark_dep),
    settings: Settings = Depends(get_settings_dep),
) -> AttackerProfilesResponse:
    profiles = read_gold_table(spark, "attacker_profiles", settings)
    if profiles is None:
        return AttackerProfilesResponse(total=0, limit=limit, offset=offset, items=[])

    profiles = _select_profile_columns(profiles).orderBy(F.col("total_events").desc())
    total = profiles.count()
    page = profiles.offset(offset).limit(limit).collect()
    return AttackerProfilesResponse(
        total=total, limit=limit, offset=offset, items=[_profile_from_row(r) for r in page]
    )
