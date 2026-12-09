"""Test-only transform for api-cli scenarios: produces ok, filtered, and two
distinct DataError reasons so load failure grouping, filtered vs failing counts,
and retry-by-reason can be verified deterministically."""

from hie import DataError


def transform(record, context):
    action = record.get("action", "")
    rid = record.get("id", "0")
    if action == "ok":
        return {
            "resourceType": "Observation",
            "id": f"api-cli-{rid}",
            "status": "final",
            "code": {"text": "synthetic"},
            "valueString": record.get("val", "ok"),
        }
    if action == "filter":
        return []
    if action == "fail_a":
        raise DataError("missing numeric value")
    if action == "fail_b":
        raise DataError("unknown code in row")
    raise DataError(f"unexpected action {action!r}")
