@echo off
cd /d "%~dp0.."
csharp\dist\web\CoBuy.Web.exe --port 8080
pause
