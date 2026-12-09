"""Test-only transform that cannot be imported: the worker never becomes ready."""

import hv_module_that_does_not_exist  # noqa: F401


def transform(record, context):
    return None
