"""Test transform: passes FHIR resources through, a few milliseconds each, so
a file of a few hundred records takes a while to transform. Each resource
carries, in `meta.source`, the instant it was transformed (epoch ms)."""

import time


def transform(record, context):
    time.sleep(0.008)
    record["meta"] = {"source": f"urn:transformed-at:{int(time.time() * 1000)}"}
    return record
