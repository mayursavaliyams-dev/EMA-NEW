@echo off
rem Tracker nu BIJU Dhan account jodo (ek j vaar). Pachhi token roj savare jaate banse.
cd /d "%~dp0antigravity-py"
".venv\Scripts\python.exe" tools\dhan2_login.py setup
echo.
pause
