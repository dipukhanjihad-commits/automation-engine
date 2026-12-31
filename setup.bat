@echo off
rem Creates the .venv environment for automation-engine and installs its packages.
rem Safe to run again: it reuses .venv and updates the packages.
setlocal
cd /d "%~dp0"

set "PY="
for %%V in (3.13 3.12) do if not defined PY (
    py -%%V -c "import sys" >nul 2>&1 && set "PY=py -%%V"
)
if not defined PY (
    python -c "import sys; sys.exit(sys.version_info < (3, 12))" >nul 2>&1 && set "PY=python"
)
if not defined PY (
    echo Python 3.12 or newer was not found. Get it from https://www.python.org/downloads/
    pause
    exit /b 1
)

if not exist ".venv\Scripts\python.exe" (
    echo Creating .venv ...
    %PY% -m venv .venv
)
if not exist ".venv\Scripts\python.exe" (
    echo Could not create .venv.
    pause
    exit /b 1
)

echo Installing packages ...
".venv\Scripts\python.exe" -m pip install --disable-pip-version-check -r requirements.txt
if errorlevel 1 (
    echo Installing packages failed. Check the messages above.
    pause
    exit /b 1
)

echo.
echo Ready. Start it with:
echo   .venv\Scripts\python.exe main.py run
pause
