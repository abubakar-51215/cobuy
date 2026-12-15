@echo off
cd /d "%~dp0.."
python -m src.web.server --port 8080
pause
