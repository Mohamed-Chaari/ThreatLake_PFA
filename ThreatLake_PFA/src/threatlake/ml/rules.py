"""Service-scan rule: flag an IP that touched more than one honeypot service.

Why services and not ports: HoneyDB never reports a destination port. Why
"more than 1": on a real day of data, 331 of 332 IPs touched exactly one
service, so 2 or more is already unusual (see ARCHITECTURE.md).
"""

SERVICE_SCAN_THRESHOLD = 1


def service_scan_rule(distinct_services: int) -> bool:
    return distinct_services > SERVICE_SCAN_THRESHOLD
