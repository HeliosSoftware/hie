"""Test transform: one CSV row (`id`) becomes two resources, a Patient and an
Observation about it, so one record owns two batch entries."""


def transform(record, context):
    n = record["id"]
    return [
        {"resourceType": "Patient", "id": f"p{n}"},
        {
            "resourceType": "Observation",
            "id": f"o{n}",
            "status": "final",
            "code": {"text": "pair"},
            "subject": {"reference": f"Patient/p{n}"},
        },
    ]
