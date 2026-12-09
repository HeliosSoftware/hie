"""Test-only module next to the runtime transforms. A transform must not be able
to import it: the worker runs with `-I`, so the transform's directory is not on
its path."""

SIBLING = True


def transform(record, context):
    return None
