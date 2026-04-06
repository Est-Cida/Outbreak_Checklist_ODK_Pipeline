@echo off
REM setup.bat  –  Windows equivalent of setup.sh
REM Run once before first use:  setup.bat

setlocal

set SCRIPT_DIR=%~dp0
set VENV_DIR=%SCRIPT_DIR%.venv

echo Creating virtual environment at %VENV_DIR%
python -m venv "%VENV_DIR%"

echo Upgrading pip
"%VENV_DIR%\Scripts\pip.exe" install --quiet --upgrade pip

echo Installing dependencies
"%VENV_DIR%\Scripts\pip.exe" install --quiet -r "%SCRIPT_DIR%requirements.txt"

echo.
echo Setup complete.
echo.
echo Next steps:
echo   1. Copy .env.example to .env and fill in your credentials
echo   2. Run once to test:  .venv\Scripts\python.exe run.py --once
echo   3. Start daily scheduler:  .venv\Scripts\python.exe run.py

endlocal
