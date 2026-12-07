"""Test transform: passes FHIR resources through, a few milliseconds each, so
a file of a few hundred records takes a while to transform. Each resource
carries, in `meta.source`, when it was transformed: milliseconds of the
host's monotonic clock, which a stepped wall clock does not move."""

import time


def transform(record, context):
    time.sleep(0.008)
    record["meta"] = {"source": f"urn:transformed-at:{time.monotonic_ns() // 1_000_000}"}
    return record
