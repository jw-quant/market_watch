@echo off
rem Runs from wherever the repo is cloned (C:\repos\market_watch).
cd /d "%~dp0.."
if not exist logs mkdir logs
echo [%date% %time%] Starting premarket.py >> logs\scheduler.log 2>&1
python jobs\premarket.py >> logs\scheduler.log 2>&1
echo [%date% %time%] premarket.py finished with exit code %errorlevel% >> logs\scheduler.log 2>&1
