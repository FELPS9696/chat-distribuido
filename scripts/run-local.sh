#!/usr/bin/env bash
# Duas cópias do Flask (5001 e 5002) apontando para o mesmo Redis local.
#   docker run -d --rm -p 6379:6379 redis:7.2-alpine
#   pip install -r requirements.txt && ./scripts/run-local.sh
set -e
export REDIS_URL="${REDIS_URL:-redis://localhost:6379/0}"
trap 'kill 0' EXIT
INSTANCE=local-5001 PORT=5001 python wsgi.py &
INSTANCE=local-5002 PORT=5002 python wsgi.py &
wait
