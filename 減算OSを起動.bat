@echo off
chcp 65001 >nul
setlocal EnableExtensions
cd /d "%~dp0"

rem ====================================================================
rem  Subtractive Cognitive OS - One-Click Launcher (Windows)
rem  - 既に 8080 で LLM サーバーが起動していればそのまま接続
rem  - 未起動なら models\*.gguf または Hugging Face から Gemma 4 12B を自動取得
rem ====================================================================

if "%ENGINE_BACKEND%"=="" set "ENGINE_BACKEND=llama_cpp"
if "%ENGINE_URL%"=="" set "ENGINE_URL=http://127.0.0.1:8080"
if "%ENGINE_PARALLEL%"=="" set "ENGINE_PARALLEL=1"
if "%APP_PORT%"=="" set "APP_PORT=8090"
if "%LLAMA_PORT%"=="" set "LLAMA_PORT=8080"
if "%LLAMA_CTX%"=="" set "LLAMA_CTX=16384"
if "%LLAMA_NGL%"=="" set "LLAMA_NGL=99"
if "%HF_MODEL%"=="" set "HF_MODEL=lmstudio-community/gemma-4-12B-it-QAT-GGUF:Q4_0"

rem 1) Python 検出
set "PY_CMD="
where python >nul 2>&1 && set "PY_CMD=python"
if "%PY_CMD%"=="" (
    where py >nul 2>&1 && set "PY_CMD=py -3"
)
if "%PY_CMD%"=="" (
    echo [ERROR] Python 3 が見つかりません。https://www.python.org/ からインストールしてください。
    pause
    exit /b 1
)

if not exist "kv_cache" mkdir "kv_cache"
if not exist "memory" mkdir "memory"

rem 2) 既に LLM サーバーが応答しているか確認
%PY_CMD% -c "import sys,urllib.request; urllib.request.urlopen('%ENGINE_URL%/v1/models',timeout=2); sys.exit(0)" >nul 2>&1
if not errorlevel 1 (
    echo [LLM] 既存のサーバーを検出しました: %ENGINE_URL%
    goto :START_CONTROLLER
)

rem 3) llama-server の場所を探索（同梱 engine\ 優先、次に PATH）
set "LLAMA_BIN="
if exist "engine\llama-server.exe" set "LLAMA_BIN=engine\llama-server.exe"
if "%LLAMA_BIN%"=="" (
    where llama-server >nul 2>&1 && set "LLAMA_BIN=llama-server"
)
if "%LLAMA_BIN%"=="" (
    echo [ERROR] llama-server が見つかりませんでした。
    echo.
    echo  方法1: llama.cpp のリリースから llama-server.exe を取得し、PATH か本フォルダの engine\ へ配置してください。
    echo         https://github.com/ggml-org/llama.cpp/releases
    echo  方法2: LM Studio / Ollama を起動し、環境変数 ENGINE_BACKEND と ENGINE_URL を設定して run_llama.bat を実行してください。
    echo.
    pause
    exit /b 1
)

rem 4) ローカル GGUF（models\*.gguf）があれば優先使用、無ければ HF から自動取得
set "LOCAL_GGUF="
for /f "delims=" %%F in ('dir /b /a-d "models\*.gguf" 2^>nul') do (
    if not defined LOCAL_GGUF set "LOCAL_GGUF=%CD%\models\%%F"
)

if defined LOCAL_GGUF (
    echo [LLM] ローカルモデルで llama-server を起動します: %LOCAL_GGUF%
    start "llama-server (%LLAMA_PORT%)" "%LLAMA_BIN%" -m "%LOCAL_GGUF%" --host 127.0.0.1 --port %LLAMA_PORT% -ngl %LLAMA_NGL% -c %LLAMA_CTX% --slots -np %ENGINE_PARALLEL% --slot-save-path "./kv_cache"
) else (
    echo [LLM] Hugging Face から推奨モデルを自動取得して llama-server を起動します:
    echo       %HF_MODEL%
    echo       ※初回のみモデルダウンロードに数分かかります（2回目以降はキャッシュから即起動します）。
    start "llama-server (%LLAMA_PORT%)" "%LLAMA_BIN%" -hf "%HF_MODEL%" --host 127.0.0.1 --port %LLAMA_PORT% -ngl %LLAMA_NGL% -c %LLAMA_CTX% --slots -np %ENGINE_PARALLEL% --slot-save-path "./kv_cache"
)

echo [LLM] サーバーの準備完了を待機しています (%ENGINE_URL%) ...
%PY_CMD% -c "import sys,time,urllib.request; u='%ENGINE_URL%/v1/models'; m1='[LLM] 準備完了!'; m2='  待機中... '; exec('for i in range(600):\n try:\n  urllib.request.urlopen(u,timeout=2); print(m1); sys.exit(0)\n except Exception:\n  if i%%10==0: print(m2 + str(i*2) + chr(115), flush=True)\n  time.sleep(2)\nsys.exit(1)')"
if errorlevel 1 (
    echo [ERROR] llama-server の起動確認がタイムアウトしました。別ウィンドウのログを確認してください。
    pause
    exit /b 1
)

:START_CONTROLLER
echo [Subtractive Cognitive OS] http://127.0.0.1:%APP_PORT% を起動します...
%PY_CMD% controller.py
endlocal
