"""enrichment.reputation: the known_bad join, the unreachable case, and the evaluation."""

import pandas as pd
import requests

from threatlake.enrichment import reputation
from threatlake.enrichment.reputation import add_known_bad, fetch_bad_hosts, known_bad_rates

BAD_HOSTS = [{"remote_host": "6.6.6.6", "count": 100, "last_seen": "2026-12-01"}]


def test_known_bad_is_true_for_listed_ips_and_false_for_the_rest(spark):
    ips = spark.createDataFrame([("6.6.6.6",), ("1.1.1.1",)], ["src_ip"])
    rows = {r["src_ip"]: r["known_bad"] for r in add_known_bad(ips, spark, BAD_HOSTS).collect()}
    assert rows == {"6.6.6.6": True, "1.1.1.1": False}


def test_known_bad_is_null_when_the_list_is_unavailable(spark):
    ips = spark.createDataFrame([("6.6.6.6",)], ["src_ip"])
    assert add_known_bad(ips, spark, None).first()["known_bad"] is None


def test_unreachable_api_gives_none_and_a_warning_instead_of_crashing(monkeypatch, capsys):
    def no_network(*args, **kwargs):
        raise requests.ConnectionError("no route to honeydb.io")

    monkeypatch.setattr(reputation.requests, "get", no_network)
    monkeypatch.setattr(reputation, "honeydb_headers", lambda: {})
    assert fetch_bad_hosts() is None
    assert "WARNING" in capsys.readouterr().out


def test_missing_api_keys_give_none_too(monkeypatch):
    def missing_keys():
        raise KeyError("HONEYDB_API_ID")

    monkeypatch.setattr(reputation, "honeydb_headers", missing_keys)
    assert fetch_bad_hosts() is None


def test_known_bad_rates_compare_flagged_and_other_ips():
    profiles = pd.DataFrame(
        {"src_ip": ["a", "b", "c", "d"], "known_bad": [True, False, True, False]}
    )
    flagged_rate, other_rate = known_bad_rates(profiles, flagged_ips={"a", "b"})
    assert (flagged_rate, other_rate) == (0.5, 0.5)
    assert known_bad_rates(profiles, flagged_ips={"a", "c"}) == (1.0, 0.0)


def test_known_bad_rates_are_none_without_the_list():
    profiles = pd.DataFrame({"src_ip": ["a"], "known_bad": [None]})
    assert known_bad_rates(profiles, flagged_ips={"a"}) is None
