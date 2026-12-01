"""Offline GeoIP lookups with MaxMind's free GeoLite2 files (no network call).

An IP that isn't in the database (e.g. a private range) gets null location
fields; that is normal, not an error.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from pathlib import Path

import geoip2.database
import geoip2.errors
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

_LOOKUP_SCHEMA = StructType(
    [
        StructField("src_ip", StringType()),
        StructField("country", StringType()),
        StructField("city", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("asn", IntegerType()),
        StructField("asn_org", StringType()),
    ]
)


@dataclass(frozen=True)
class GeoInfo:
    country: str | None = None
    city: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    asn: int | None = None
    asn_org: str | None = None


class GeoEnricher:
    """Opens the City and ASN databases once and looks IPs up in both."""

    def __init__(self, city_db: str | Path, asn_db: str | Path) -> None:
        for path in (Path(city_db), Path(asn_db)):
            if not path.is_file():
                raise FileNotFoundError(
                    f"{path} not found. Download GeoLite2-City.mmdb and GeoLite2-ASN.mmdb "
                    "from a free MaxMind account into data/geoip/."
                )
        self._city = geoip2.database.Reader(str(city_db))
        self._asn = geoip2.database.Reader(str(asn_db))

    def lookup(self, ip: str) -> GeoInfo:
        info = {}
        try:
            city = self._city.city(ip)
            info.update(
                country=city.country.iso_code,
                city=city.city.name,
                latitude=city.location.latitude,
                longitude=city.location.longitude,
            )
        except (geoip2.errors.AddressNotFoundError, ValueError):
            pass  # not in the database: leave the location empty
        try:
            asn = self._asn.asn(ip)
            info.update(asn=asn.autonomous_system_number, asn_org=asn.autonomous_system_organization)
        except (geoip2.errors.AddressNotFoundError, ValueError):
            pass
        return GeoInfo(**info)

    def __enter__(self) -> GeoEnricher:
        return self

    def __exit__(self, *_: object) -> None:
        self._city.close()
        self._asn.close()


def enrich_geo(df: DataFrame, spark: SparkSession, enricher: GeoEnricher) -> DataFrame:
    """Add country/city/latitude/longitude/asn/asn_org to df, matched on src_ip."""
    # Each distinct IP is looked up once, on the driver: a few hundred IPs per run.
    ips = [row["src_ip"] for row in df.select("src_ip").distinct().collect()]
    lookups = [{"src_ip": ip, **asdict(enricher.lookup(ip))} for ip in ips]
    return df.join(spark.createDataFrame(lookups, schema=_LOOKUP_SCHEMA), on="src_ip", how="left")
