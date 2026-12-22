#!/usr/bin/env bash
set -euo pipefail

pick_free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
}

REDIS_PORT="$(pick_free_port)"
LOCALSTACK_PORT="$(pick_free_port)"
while [ "$LOCALSTACK_PORT" = "$REDIS_PORT" ]; do
  LOCALSTACK_PORT="$(pick_free_port)"
done

REDIS_CONTAINER="tessera-it-redis-$$"
LOCALSTACK_CONTAINER="tessera-it-localstack-$$"

cleanup() {
  docker rm -f "$REDIS_CONTAINER" "$LOCALSTACK_CONTAINER" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker run -d --name "$REDIS_CONTAINER" -p "127.0.0.1:${REDIS_PORT}:6379" redis:7-alpine redis-server --databases 32 >/dev/null
docker run -d --name "$LOCALSTACK_CONTAINER" -p "127.0.0.1:${LOCALSTACK_PORT}:4566" -e SERVICES=sqs,s3,dynamodb,kms localstack/localstack:4.14.0 >/dev/null

deadline=$((SECONDS + 60))
redis_ready=false
localstack_ready=false

while [ "$SECONDS" -lt "$deadline" ]; do
  if [ "$redis_ready" != "true" ]; then
    if [ "$(docker exec "$REDIS_CONTAINER" redis-cli -n 25 PING 2>/dev/null || true)" = "PONG" ]; then
      redis_ready=true
    fi
  fi
  if [ "$localstack_ready" != "true" ]; then
    if health_json="$(curl -sf "http://127.0.0.1:${LOCALSTACK_PORT}/_localstack/health" 2>/dev/null)"; then
      if python3 -c 'import json,sys; s=json.loads(sys.argv[1]).get("services",{}); sys.exit(0 if all(s.get(k) in ("running","available") for k in ("sqs","s3","dynamodb","kms")) else 1)' "$health_json"; then
        localstack_ready=true
      fi
    fi
  fi
  if [ "$redis_ready" = "true" ] && [ "$localstack_ready" = "true" ]; then
    break
  fi
  sleep 1
done

if [ "$redis_ready" != "true" ] || [ "$localstack_ready" != "true" ]; then
  echo "Timed out waiting for ephemeral services (redis=$redis_ready, localstack=$localstack_ready)." >&2
  docker logs "$REDIS_CONTAINER" >&2 || true
  docker logs "$LOCALSTACK_CONTAINER" >&2 || true
  exit 1
fi

export TEST_REDIS_URL="redis://127.0.0.1:${REDIS_PORT}/25"
export TEST_SQS_ENDPOINT_URL="http://127.0.0.1:${LOCALSTACK_PORT}"
export TEST_DYNAMODB_ENDPOINT_URL="http://127.0.0.1:${LOCALSTACK_PORT}"

if command -v cargo-nextest >/dev/null 2>&1; then
  if [ "$#" -eq 0 ]; then
    cargo nextest run --workspace --features tessera/it-sqs
  else
    cargo nextest run --features tessera/it-sqs "$@"
  fi
else
  python3 - "$@" <<'PY'
import concurrent.futures
import json
import os
import subprocess
import sys
import time

VALUE_FLAGS = {
    "-p",
    "--package",
    "--test",
    "--bin",
    "--example",
    "--manifest-path",
    "--target",
    "--profile",
    "--features",
}

raw_args = sys.argv[1:]
cargo_args: list[str] = []
bin_args: list[str] = []

if "--" in raw_args:
    split = raw_args.index("--")
    pre_args = raw_args[:split]
    bin_args = raw_args[split + 1 :]
else:
    pre_args = raw_args

i = 0
while i < len(pre_args):
    arg = pre_args[i]
    if arg in VALUE_FLAGS:
        cargo_args.append(arg)
        if i + 1 < len(pre_args):
            cargo_args.append(pre_args[i + 1])
            i += 2
            continue
    elif arg.startswith("-"):
        cargo_args.append(arg)
    else:
        bin_args.append(arg)
    i += 1

if not raw_args:
    cargo_args = ["--workspace"]

cmd = [
    "cargo",
    "test",
    "--no-run",
    "--message-format=json",
    "--features",
    "tessera/it-sqs",
    *cargo_args,
]
proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
assert proc.stdout is not None

targets: list[tuple[str, str]] = []
seen: set[str] = set()
for line in proc.stdout:
    try:
        msg = json.loads(line)
    except json.JSONDecodeError:
        continue
    if msg.get("reason") != "compiler-artifact":
        continue
    profile = msg.get("profile") or {}
    exe = msg.get("executable")
    if not profile.get("test") or not exe or exe in seen:
        continue
    seen.add(exe)
    target = msg.get("target") or {}
    name = target.get("name") or os.path.basename(exe)
    targets.append((name, exe))

build_rc = proc.wait()
if build_rc != 0:
    sys.exit(build_rc)

if not targets:
    print("No test binaries produced.", file=sys.stderr)
    sys.exit(1)

jobs = int(os.environ.get("TEST_JOBS", "16"))
if jobs < 1:
    print(f"TEST_JOBS must be >= 1, got {jobs}", file=sys.stderr)
    sys.exit(1)


def run_one(item: tuple[str, str]) -> tuple[str, int, float, str]:
    name, exe = item
    started = time.monotonic()
    res = subprocess.run(
        [exe, *bin_args],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    elapsed = time.monotonic() - started
    return name, res.returncode, elapsed, res.stdout


phase_start = time.monotonic()
results: list[tuple[str, int, float, str]] = []
with concurrent.futures.ThreadPoolExecutor(max_workers=min(jobs, len(targets))) as pool:
    for res in pool.map(run_one, targets):
        results.append(res)
phase_elapsed = time.monotonic() - phase_start

failed = 0
for name, rc, elapsed, out in results:
    status_label = "PASS" if rc == 0 else f"FAIL (exit {rc})"
    print(f"=== {status_label} [{elapsed:6.2f}s] {name} ===")
    if out:
        print(out, end="" if out.endswith("\n") else "\n")
    if rc != 0:
        failed += 1

passed = len(results) - failed
print(
    f"Parallel summary [{phase_elapsed:.2f}s] {len(results)} binaries "
    f"(jobs={min(jobs, len(targets))}): {passed} passed, {failed} failed"
)
sys.exit(1 if failed else 0)
PY
fi
