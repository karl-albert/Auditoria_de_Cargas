@echo off
title Monitor Web de Cargas - Karl
cd /d "%~dp0"
start "" "http://localhost:5050"
if exist "C:\Python314\python.exe" (
    "C:\Python314\python.exe" app_monitor_web.py
) else (
    python app_monitor_web.py
)
pause
