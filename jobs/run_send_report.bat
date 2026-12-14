@echo off
rem Runs from wherever the repo is cloned (C:\repos\market_watch).
cd /d "%~dp0.."
if not exist logs mkdir logs
echo [%date% %time%] Starting send_report.py >> logs\scheduler.log 2>&1
python jobs\send_report.py >> logs\scheduler.log 2>&1
echo [%date% %time%] send_report.py finished with exit code %errorlevel% >> logs\scheduler.log 2>&1
