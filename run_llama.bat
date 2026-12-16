@echo off
chcp 65001 >nul
setlocal
set ENGINE_BACKEND=llama_cpp
if "%ENGINE_URL%"=="" set ENGINE_URL=http://127.0.0.1:8080
if "%ENGINE_PARALLEL%"=="" set ENGINE_PARALLEL=1
if "%APP_PORT%"=="" set APP_PORT=8090
echo [Subtractive Cognitive OS] backend=%ENGINE_BACKEND% engine=%ENGINE_URL% slots=%ENGINE_PARALLEL% port=%APP_PORT%
python controller.py
endlocal
