#!/usr/bin/env bash
# Upload one file to the running stack and wait until a worker has processed it.
set -euo pipefail
api=${API_URL:-http://localhost:8000}

for _ in $(seq 60); do
  curl -fsS "$api/health" >/dev/null 2>&1 && break
  sleep 1
done

file=$(mktemp --suffix=.csv 2>/dev/null || echo "/tmp/vectorflow-smoke.csv")
printf 'name,amount\nalpha,10\nbeta,20\n' >"$file"
id=$(curl -fsS -F "file=@$file" "$api/documents/upload" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
rm -f "$file"

for _ in $(seq 60); do
  state=$(curl -fsS "$api/documents/$id" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])')
  echo "document $id: $state"
  [ "$state" = completed ] && { curl -fsS "$api/documents/$id/chunks"; echo; exit 0; }
  [ "$state" = failed ] && exit 1
  sleep 1
done
echo "timed out" >&2
exit 1
