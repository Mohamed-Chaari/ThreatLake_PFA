"""Reputation: HoneyDB's list of known-bad IPs (one API call per pipeline run).

The list comes from the same HoneyDB community network as our events, so it is
a consistency check for the detectors, not independent ground truth.
"""

from __future__ import annotations

import pandas as pd
import requests
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from threatlake.common.config import Settings, honeydb_headers
from threatlake.transform.gold.writer import write_gold_table

BAD_HOSTS_URL = "https://honeydb.io/api/bad-hosts"
BAD_HOSTS_SCHEMA = StructType(
    [
        StructField("remote_host", StringType()),
        StructField("count", LongType()),  # how many times HoneyDB has seen it
        StructField("last_seen", StringType()),
    ]
)


def fetch_bad_hosts() -> list[dict] | None:
    """Rows like {"remote_host", "count", "last_seen"}, or None if unavailable.

    Never raises: the pipeline must still run when the list can't be fetched.
    """
    try:
        response = requests.get(BAD_HOSTS_URL, headers=honeydb_headers(), timeout=30)
        response.raise_for_status()
        return response.json()
    # Network/HTTP error, bad JSON, or missing API keys.
    except (requests.RequestException, ValueError, KeyError) as error:
        print(f"WARNING: bad-hosts list unavailable ({error!r}); known_bad will be null.")
        return None


def add_known_bad(df: DataFrame, spark: SparkSession, bad_hosts: list[dict] | None) -> DataFrame:
    """Add known_bad per src_ip: True/False, or null when the list is unavailable."""
    if bad_hosts is None:
        return df.withColumn("known_bad", F.lit(None).cast("boolean"))
    bad_ips = sorted({row["remote_host"] for row in bad_hosts})
    bad = spark.createDataFrame([(ip, True) for ip in bad_ips], "src_ip string, known_bad boolean")
    # Left join keeps every IP; the ones not on the list get null, filled in as False.
    return df.join(bad, on="src_ip", how="left").fillna(False, subset=["known_bad"])


def write_bad_hosts(spark: SparkSession, bad_hosts: list[dict], settings: Settings | None = None) -> None:
    """Save this run's list as the small gold table `bad_hosts`."""
    write_gold_table(spark.createDataFrame(bad_hosts, schema=BAD_HOSTS_SCHEMA), "bad_hosts", settings)


def known_bad_rates(profiles: pd.DataFrame, flagged_ips: set[str]) -> tuple[float, float] | None:
    """Share of flagged IPs that are known bad, and the same share for every other IP.

    A validation signal, not accuracy: None when known_bad is unavailable.
    """
    if profiles["known_bad"].isna().all():
        return None
    is_flagged = profiles["src_ip"].isin(flagged_ips)
    return profiles[is_flagged]["known_bad"].mean(), profiles[~is_flagged]["known_bad"].mean()
