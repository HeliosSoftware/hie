"""Test-only transform for the sources scenarios: any record (a CSV row, an
NDJSON line, a database row, a parsed HL7 v2 message) becomes one Basic
resource whose id is derived from the record, so the same record always
updates the same resource. The record itself travels as `code.text`."""

import hashlib
import json


def transform(record, context):
    text = json.dumps(record, sort_keys=True, ensure_ascii=False)
    rid = "hv-" + hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]
    return {"resourceType": "Basic", "id": rid, "code": {"text": text}}
