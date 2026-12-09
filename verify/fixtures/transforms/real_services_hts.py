"""Test-only transform of the real-services lane: codes checked against a real
terminology server holding a small synthetic CodeSystem and ConceptMap.

Columns: patient, code, value. `code` is a code of the synthetic system, or a
local code the server's ConceptMap maps to one; anything else is a data error.
"""

from hie import DataError, has_code_system, lookup, translate

SYSTEM = "urn:hie-verify:lab-codes"
LOCAL = "urn:hie-verify:lab-local"
IDENTIFIER_SYSTEM = "urn:hie-verify:real-services:hts"


def transform(record, context):
    if not has_code_system(SYSTEM):
        raise DataError("the terminology server does not hold the synthetic code system")
    given = record["code"]
    code = given
    known = lookup(SYSTEM, code)
    if not known:
        mapped = translate(code, LOCAL, SYSTEM)
        if not mapped:
            raise DataError(f"code {given!r} is neither in the code system nor in its map")
        code = mapped["code"]
        known = lookup(SYSTEM, code)
        if not known:
            raise DataError(f"the map names {code!r}, which the code system does not hold")
    return {
        "resourceType": "Observation",
        "identifier": [{"system": IDENTIFIER_SYSTEM, "value": f"{record['patient']}|{given}"}],
        "status": "final",
        "code": {"coding": [{"system": SYSTEM, "code": code, "display": known["display"]}]},
        "subject": {"reference": record["patient"]},
        "valueQuantity": {"value": float(record["value"])},
    }
