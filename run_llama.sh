#!/usr/bin/env bash
set -euo pipefail
export ENGINE_BACKEND="${ENGINE_BACKEND:-llama_cpp}"
export ENGINE_URL="${ENGINE_URL:-http://127.0.0.1:8080}"
export ENGINE_PARALLEL="${ENGINE_PARALLEL:-1}"
export APP_PORT="${APP_PORT:-8090}"
echo "[Subtractive Cognitive OS] backend=$ENGINE_BACKEND engine=$ENGINE_URL slots=$ENGINE_PARALLEL port=$APP_PORT"
python3 controller.py
