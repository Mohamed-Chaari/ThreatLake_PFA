"""threatlake.ml.rules.service_scan_rule: fires only when one IP touched
MORE than SERVICE_SCAN_THRESHOLD distinct services in the window."""

from __future__ import annotations

from threatlake.ml.rules import SERVICE_SCAN_THRESHOLD, service_scan_rule


def test_one_service_is_normal() -> None:
    assert SERVICE_SCAN_THRESHOLD == 1
    assert service_scan_rule(1) is False


def test_two_or_more_services_fire() -> None:
    assert service_scan_rule(2) is True
    assert service_scan_rule(3) is True  # the real 66.240.246.222 case


def test_threshold_is_overridable() -> None:
    assert service_scan_rule(3, threshold=2) is True
    assert service_scan_rule(2, threshold=2) is False
