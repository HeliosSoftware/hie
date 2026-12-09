"""Test-only transform that takes longer to import than a short startup budget."""

import time

time.sleep(5)


def transform(record, context):
    return None
