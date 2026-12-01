"""ml.rules.service_scan_rule: one service is normal, two or more fire."""

from threatlake.ml.rules import service_scan_rule


def test_one_service_is_normal():
    assert service_scan_rule(1) is False


def test_two_or_more_services_fire():
    assert service_scan_rule(2) is True
    assert service_scan_rule(3) is True
