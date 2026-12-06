@echo off
setlocal
cd /d "%~dp0"
".venv\Scripts\python.exe" main.py %* >> etl.log 2>&1
exit /b %errorlevel%
