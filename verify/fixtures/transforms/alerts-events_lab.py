"""Test-only transform of the alerts-events scenarios: CSV rows `id,value`.

A number becomes one Observation identified by `id`; `skip` is filtered out on
purpose (no resources); `slow` waits three seconds, then counts as `1`; any
other value is a data error.
"""

import time

from hie import DataError

SYSTEM = "urn:hie-verify:alerts-events"


def transform(record, context):
    value = (record.get("value") or "").strip()
    if value == "skip":
        return None
    if value == "slow":
        time.sleep(3)
        value = "1"
    try:
        number = float(value)
    except ValueError:
        raise DataError(f"value {value!r} is not a number") from None
    return {
        "resourceType": "Observation",
        "identifier": [{"system": SYSTEM, "value": record["id"]}],
        "status": "final",
        "code": {"text": "synthetic"},
        "valueQuantity": {"value": number},
    }
