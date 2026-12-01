"""Service-scan rule: a fixed-threshold detector that runs alongside
IsolationForest (see threatlake.ml.score_events for how the two combine).

WHAT IT FLAGS: one source IP touching more than one honeypot service
(SSH, HTTP, PostgreSQL, ...) within the 60-second trailing window - a
scanner sweeping several services in one burst.

WHY SERVICES, NOT PORTS: this was originally a port-scan rule ("many
distinct destination ports"). HoneyDB never reports a destination port,
so on real data that rule could never fire. HoneyDB does report which
emulated service was hit, and probing several services in a burst is the
service-level version of a port scan.

WHY THE THRESHOLD IS 1 (i.e. 2+ services flags): measured on a real
whole-day sample (2026-11-30, 6,000 events, 332 IPs). 5,972 events from
331 IPs never had more than one service in their 60s window. One IP
(66.240.246.222) hit SSH, PostgreSQL and HTTP within 4 seconds. "More
than 1" is the smallest value normal traffic never reached; "more than 2"
would just be tuned to that single IP's count of 3. On that run the rule
flagged all 28 of the IP's events; IsolationForest flagged 21 of them (the
ones with 3 services in the window), so 7 alerts came from the rule alone.

WHY A RULE NEXT TO A MODEL: IsolationForest's ``contamination`` fixes how
many events it flags per batch, and it can only say "unusual". The rule
fires per event, independent of the rest of the batch, and its reason
fits in one sentence.
"""

from __future__ import annotations

__all__ = ["SERVICE_SCAN_THRESHOLD", "service_scan_rule"]

#: Flag when an IP touched MORE than this many distinct services in the window.
SERVICE_SCAN_THRESHOLD = 1


def service_scan_rule(distinct_services: int, threshold: int = SERVICE_SCAN_THRESHOLD) -> bool:
    """True if one IP touched more than ``threshold`` distinct services in
    the trailing window (feature: distinct_services_touched_by_src_ip_in_window).
    """
    return distinct_services > threshold
