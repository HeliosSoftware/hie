"""Test-only transform for hie-verify's runtime scenarios.

A CSV row `key,mode,value` decides what the transform does with it: return a
resource, several, none, raise, crash, hang, eat memory, write a large file,
open too many files, write to standard output, start a child, report its
environment, or wait on a barrier file. Every resource it returns is an
Observation identified by `urn:hv:runtime|<key>`, so a re-send is an update.
"""

import json
import os
import subprocess
import sys
import time

from hie import DataError, TerminologyError

SYSTEM = "urn:hv:runtime"


def observation(key, text, value=None):
    resource = {
        "resourceType": "Observation",
        "identifier": [{"system": SYSTEM, "value": key}],
        "status": "final",
        "code": {"text": text},
    }
    if value is not None:
        resource["valueString"] = value
    return resource


def wait_for(path, seconds=120):
    deadline = time.monotonic() + seconds
    while not os.path.exists(path):
        if time.monotonic() > deadline:
            raise RuntimeError("barrier never opened")
        time.sleep(0.02)


def transform(record, context):
    key = record.get("key", "")
    mode = record.get("mode", "ok")
    value = record.get("value", "")

    if mode == "ok":
        return observation(key, "ok", value or None)
    if mode == "many":
        return [observation(key, "first"), observation(key + "-b", "second")]
    if mode == "filtered":
        return None
    if mode == "empty":
        return []
    if mode == "data":
        raise DataError(f"value {value!r} is not acceptable")
    if mode == "noident":
        return {"resourceType": "Observation", "status": "final", "code": {"text": key}}
    if mode == "badident":
        return {"resourceType": "Observation", "identifier": [{"system": SYSTEM}], "code": {"text": key}}
    if mode == "raise":
        raise ValueError(f"exploded on {key}")
    if mode == "server":
        return observation("refuse-" + key, "refused by the server")
    if mode == "invalid":
        # Not JSON: the worker cannot write a reply, and its process ends.
        return {"resourceType": "Observation", "identifier": [{"system": SYSTEM, "value": key}], "x": {1, 2}}
    if mode == "exit":
        os._exit(int(value or 3))
    if mode == "kill":
        os.kill(os.getpid(), 9)
    if mode == "sleep":
        time.sleep(float(value or 30))
        return observation(key, "slept")
    if mode == "memory":
        hog = bytearray(1024 * 1024 * int(value or 1024))
        return observation(key, f"allocated {len(hog)}")
    if mode == "file":
        with open("big.bin", "wb") as f:
            f.write(b"\0" * (1024 * 1024 * int(value or 4)))
        return observation(key, "wrote a file")
    if mode == "fds":
        held = [open(os.devnull) for _ in range(int(value or 1000))]
        return observation(key, f"opened {len(held)}")
    if mode == "stdout":
        print("hv: a print() from the transform")
        sys.stdout.write("hv: sys.stdout.write\n")
        os.write(1, b"hv: raw write to file descriptor 1\n")
        subprocess.run(["echo", "hv: a child writing to its stdout"], check=True)
        return observation(key, "noisy")
    if mode == "child":
        child = subprocess.Popen(["sleep", value or "600"])
        return observation(key, "started a child", str(child.pid))
    if mode == "pid":
        return observation(key, "pid", str(os.getpid()))
    if mode == "env":
        return observation(key, "env", json.dumps(dict(os.environ), sort_keys=True))
    if mode == "isolation":
        try:
            import runtime_sibling  # noqa: F401  (next to this file, never on its path)

            sibling = True
        except ImportError:
            sibling = False
        cwd = os.getcwd()
        facts = {
            "isolated": sys.flags.isolated,
            "no_bytecode": sys.flags.dont_write_bytecode,
            "utf8": sys.flags.utf8_mode,
            "sibling_importable": sibling,
            "cwd": cwd,
            "cwd_entries": sorted(os.listdir(cwd)),
            "pgid_is_pid": os.getpgrp() == os.getpid(),
        }
        return observation(key, "isolation", json.dumps(facts, sort_keys=True))
    if mode == "transient":
        raise TerminologyError("the terminology server is away for now")
    if mode == "barrier":
        # `value` is a path: say we started, then wait until it exists.
        with open(value + ".started", "a") as f:
            f.write(f"{key} {os.getpid()}\n")
        wait_for(value)
        return observation(key, "after the barrier", str(os.getpid()))
    if mode == "count":
        # `value` is a path: append this run, so a test counts runs per row.
        with open(value, "a") as f:
            f.write(f"{key}\n")
        return observation(key, "counted")
    raise DataError(f"unknown mode {mode!r}")
