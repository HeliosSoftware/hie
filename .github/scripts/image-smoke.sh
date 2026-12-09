#!/usr/bin/env bash
# Smoke test of a built image: the engine, its user, the writable folders and
# one MLLP message acknowledged by the example source.
#
# Usage: image-smoke.sh IMAGE SUFFIX
# SUFFIX makes the volume and container names unique on a shared Docker server;
# both are removed when the script ends, whatever the outcome.
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: $0 IMAGE SUFFIX" >&2
  exit 2
fi
image=$1
volume=hie-smoke-$2
container=hie-smoke-mllp-$2

cleanup() {
  docker rm -f "$container" >/dev/null 2>&1 || true
  docker volume rm -f "$volume" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Sends one ADT message over MLLP and expects an AA acknowledgement.
mllp_client='
import socket, time
msg = "MSH|^~\\&|CI|CI|HIE|HFS|20260101000000||ADT^A01|CI0001|P|2.5.1\rPID|1||1^^^CI^MR||Doe^Jane\r"
for _ in range(60):
    try:
        s = socket.create_connection(("127.0.0.1", 2575), timeout=10)
        break
    except OSError:
        time.sleep(0.5)
else:
    raise SystemExit("the MLLP listener did not come up")
s.sendall(b"\x0b" + msg.encode() + b"\x1c\r")
ack = b""
while not ack.endswith(b"\x1c\r"):
    chunk = s.recv(4096)
    if not chunk:
        break
    ack += chunk
print(ack.decode(errors="replace").replace("\r", "\n"))
if b"MSA|AA" not in ack:
    raise SystemExit("no AA acknowledgement")
'

docker run --rm "$image" check
docker run --rm --entrypoint python3 "$image" --version
test "$(docker run --rm --entrypoint id "$image" -u)" = 10001
docker run --rm -v "$volume:/hie/data" "$image" check
# A new volume and the unmounted directories are writable.
docker run --rm -v "$volume:/hie/data" --entrypoint touch "$image" \
  /hie/data/probe /hie/inbox/probe /hie/sources/probe /hie/transforms/probe /hie/spool/probe
# So are they for another UID in group 10001 (`--user <host uid>:10001`).
docker run --rm --user 12345:10001 --entrypoint sh "$image" -c \
  'mkdir -p /hie/spool/adt /hie/inbox/x && touch /hie/data/p /hie/sources/p /hie/transforms/p /hie/spool/adt/p'
# The MLLP example spools and acknowledges a message.
docker run -d --name "$container" --entrypoint sh "$image" -c \
  'cp sources/adt-mllp.yaml.example sources/adt-mllp.yaml && exec hie' >/dev/null
if ! docker exec "$container" python3 -I -c "$mllp_client" \
  || [ -z "$(docker exec "$container" find /hie/spool/adt -type f)" ]; then
  docker logs "$container"
  exit 1
fi
echo "image smoke test passed: $image"
