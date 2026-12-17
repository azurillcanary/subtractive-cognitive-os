#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

export ENGINE_BACKEND="${ENGINE_BACKEND:-llama_cpp}"
export ENGINE_URL="${ENGINE_URL:-http://127.0.0.1:8080}"
export ENGINE_PARALLEL="${ENGINE_PARALLEL:-1}"
export APP_PORT="${APP_PORT:-8090}"
LLAMA_PORT="${LLAMA_PORT:-8080}"
LLAMA_CTX="${LLAMA_CTX:-16384}"
LLAMA_NGL="${LLAMA_NGL:-99}"
HF_MODEL="${HF_MODEL:-lmstudio-community/gemma-4-12B-it-QAT-GGUF:Q4_0}"

mkdir -p kv_cache memory
LLAMA_PID=""
cleanup() {
  if [[ -n "${LLAMA_PID}" ]] && kill -0 "${LLAMA_PID}" 2>/dev/null; then
    echo "[LLM] llama-server (PID=${LLAMA_PID}) を停止します..."
    kill "${LLAMA_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

if python3 -c "import urllib.request; urllib.request.urlopen('${ENGINE_URL}/v1/models', timeout=2)" >/dev/null 2>&1; then
  echo "[LLM] 既存のサーバーを検出しました: ${ENGINE_URL}"
else
  LLAMA_BIN=""
  if [[ -x "./engine/llama-server" ]]; then
    LLAMA_BIN="./engine/llama-server"
  elif command -v llama-server >/dev/null 2>&1; then
    LLAMA_BIN="llama-server"
  else
    echo "[ERROR] llama-server が見つかりません。llama.cpp を導入するか ./engine/llama-server に配置してください。"
    exit 1
  fi

  LOCAL_GGUF="$(ls models/*.gguf 2>/dev/null | head -n 1 || true)"
  if [[ -n "${LOCAL_GGUF}" ]]; then
    echo "[LLM] ローカルモデルで起動します: ${LOCAL_GGUF}"
    "${LLAMA_BIN}" -m "${LOCAL_GGUF}" --host 127.0.0.1 --port "${LLAMA_PORT}" -ngl "${LLAMA_NGL}" -c "${LLAMA_CTX}" --slots -np "${ENGINE_PARALLEL}" --slot-save-path "./kv_cache" &
  else
    echo "[LLM] Hugging Face から推奨モデルを自動取得して起動します: ${HF_MODEL}"
    "${LLAMA_BIN}" -hf "${HF_MODEL}" --host 127.0.0.1 --port "${LLAMA_PORT}" -ngl "${LLAMA_NGL}" -c "${LLAMA_CTX}" --slots -np "${ENGINE_PARALLEL}" --slot-save-path "./kv_cache" &
  fi
  LLAMA_PID=$!

  echo "[LLM] サーバーの準備完了を待機しています (${ENGINE_URL}) ..."
  python3 -c "import sys,time,urllib.request
u='${ENGINE_URL}/v1/models'
for i in range(600):
    try:
        urllib.request.urlopen(u, timeout=2)
        print('[LLM] 準備完了!')
        sys.exit(0)
    except Exception:
        if i % 10 == 0:
            print(f'  待機中... ({i*2}s)', flush=True)
        time.sleep(2)
sys.exit(1)"
fi

echo "[Subtractive Cognitive OS] http://127.0.0.1:${APP_PORT} を起動します..."
python3 controller.py
