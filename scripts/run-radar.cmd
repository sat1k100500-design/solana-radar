@echo off
rem 24/7 Radar PC runner: restarts localRunner.js forever (exit 75 = new code pulled from main)
cd /d "%~dp0.."
if not exist data mkdir data
:loop
for %%F in (data\runner.log) do if %%~zF GTR 20000000 move /y data\runner.log data\runner.old.log >nul
echo [%date% %time%] runner start >> data\runner.log
node src\localRunner.js >> data\runner.log 2>&1
echo [%date% %time%] runner exited with %errorlevel% >> data\runner.log
timeout /t 10 /nobreak >nul
goto loop
