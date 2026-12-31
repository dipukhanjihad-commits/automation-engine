@echo off
rem automation-engine: double-click for the menu, or run: startup.bat setup|run|build|clean
rem "startup.bat clean /y" cleans without asking.
setlocal EnableExtensions
cd /d "%~dp0" || exit /b 1
title automation-engine
if "%~1"=="" goto menu
set "ACT="
for %%A in (setup run build clean) do if /i "%~1"=="%%A" set "ACT=%%A"
if not defined ACT (
    echo Unknown option: %~1
    exit /b 1
)
call :%ACT% %2
exit /b %errorlevel%

:menu
echo.
echo ==== automation-engine ====
echo   1  Set up the environment
echo   2  Run
echo   3  Build the exe (single file)
echo   4  Delete unnecessary files and folders
echo   0  Exit
set "PICK="
set /p "PICK=Choose: "
if not defined PICK exit /b 0
if "%PICK%"=="0" exit /b 0
if "%PICK%"=="1" call :setup
if "%PICK%"=="2" call :run
if "%PICK%"=="3" call :build
if "%PICK%"=="4" call :clean
goto menu

:setup
set "PY="
for %%V in (3.13 3.12) do if not defined PY (
    py -%%V -c "import sys" >nul 2>&1 && set "PY=py -%%V"
)
if not defined PY (
    python -c "import sys; sys.exit(sys.version_info < (3, 12))" >nul 2>&1 && set "PY=python"
)
if not defined PY (
    echo Python 3.12 or newer was not found. Get it from https://www.python.org/downloads/
    exit /b 1
)
if not exist ".venv\Scripts\python.exe" (
    echo Creating .venv ...
    %PY% -m venv .venv
)
if not exist ".venv\Scripts\python.exe" (
    echo Could not create .venv.
    exit /b 1
)
echo Installing packages ...
".venv\Scripts\python.exe" -m pip install --quiet --disable-pip-version-check -r requirements.txt
if errorlevel 1 (
    echo Installing packages failed. Check the messages above.
    exit /b 1
)
echo Environment ready.
exit /b 0

:run
if not exist ".venv\Scripts\python.exe" call :setup
if not exist ".venv\Scripts\python.exe" exit /b 1
".venv\Scripts\python.exe" main.py run
if errorlevel 1 echo The program stopped with an error. See the messages above.
exit /b

:build
call :setup
if errorlevel 1 exit /b 1
".venv\Scripts\python.exe" -m pip install --quiet --disable-pip-version-check pyinstaller
if errorlevel 1 (
    echo Installing PyInstaller failed. Check the messages above.
    exit /b 1
)
echo Building, this can take a few minutes ...
".venv\Scripts\python.exe" -m PyInstaller --noconfirm --clean --log-level WARN --onefile --noconsole --name fas --distpath . --workpath build --specpath build --python-option "X utf8" main.py
if errorlevel 1 (
    echo The build failed. See the messages above.
    exit /b 1
)
if not exist "fas.exe" (
    echo The build did not make fas.exe.
    exit /b 1
)
if exist "build\" rd /s /q "build"
echo.
echo Built: %CD%\fas.exe
echo Keep it next to config.json.
echo It runs in the background without a window. To stop it, end it in Task Manager.
exit /b 0

:clean
echo This deletes only files that can be made again:
echo   .venv, venv, build, node_modules, __pycache__ and tool caches.
echo Your code, data, settings and finished exe files stay.
if /i not "%~1"=="/y" (
    choice /c YN /m "Delete them now"
    if errorlevel 2 exit /b 0
)
for %%D in (.venv venv build node_modules .pytest_cache .mypy_cache .ruff_cache) do if exist "%%D\" (
    echo Deleting %%D
    rd /s /q "%%D"
)
for /d %%D in (*.egg-info) do rd /s /q "%%D"
for /f "delims=" %%D in ('dir /s /b /ad __pycache__ 2^>nul') do if exist "%%D\" rd /s /q "%%D"
if exist ".venv\" (
    echo Some files are in use. Close the app and clean again.
    exit /b 1
)
echo Clean.
exit /b 0
