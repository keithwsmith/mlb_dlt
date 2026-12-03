@echo off
setlocal

rem ===================================================================
rem  MLB Explorer launcher
rem
rem  Put this file in the MLB Explorer project folder, next to the
rem  "backend" and "frontend" folders, and double-click it.
rem
rem  It opens two windows (close them to stop the app):
rem    MLB Explorer API  - FastAPI backend on http://localhost:8001
rem    MLB Explorer Web  - static frontend on http://localhost:5500
rem  then opens the app in your browser.
rem
rem  First time only, install the backend packages:
rem    run_mlb_explorer.bat install
rem ===================================================================

set "ROOT=%~dp0"
set "BACKEND=%ROOT%backend"
set "FRONTEND=%ROOT%frontend"
set "API_PORT=8001"
set "WEB_PORT=5500"

rem ---- Check the folders are where the README says ------------------
if not exist "%BACKEND%\main.py" (
    echo Could not find "%BACKEND%\main.py".
    echo Put this .bat file in the MLB Explorer folder, next to "backend" and "frontend".
    pause
    exit /b 1
)
if not exist "%FRONTEND%\index.html" (
    echo Could not find "%FRONTEND%\index.html".
    echo Put this .bat file in the MLB Explorer folder, next to "backend" and "frontend".
    pause
    exit /b 1
)

rem ---- Pick Python: a virtual environment if there is one ------------
set "PY=python"
if exist "%ROOT%.venv\Scripts\python.exe"    set "PY=%ROOT%.venv\Scripts\python.exe"
if exist "%BACKEND%\.venv\Scripts\python.exe" set "PY=%BACKEND%\.venv\Scripts\python.exe"

"%PY%" --version >nul 2>&1
if errorlevel 1 (
    echo Python was not found. Install Python, or create a .venv in this folder.
    pause
    exit /b 1
)
echo Using Python: %PY%

rem ---- Optional: install backend packages ----------------------------
if /i "%~1"=="install" (
    echo Installing backend packages from requirements.txt...
    "%PY%" -m pip install -r "%BACKEND%\requirements.txt"
    if errorlevel 1 (
        echo Package install failed - see the messages above.
        pause
        exit /b 1
    )
)

rem ---- Start the backend (FastAPI) -----------------------------------
echo Starting the API on http://localhost:%API_PORT% ...
start "MLB Explorer API" /D "%BACKEND%" cmd /k ""%PY%" -m uvicorn main:app --reload --port %API_PORT%"

rem ---- Start the frontend (static files) -----------------------------
echo Starting the web app on http://localhost:%WEB_PORT% ...
start "MLB Explorer Web" /D "%FRONTEND%" cmd /k ""%PY%" -m http.server %WEB_PORT%"

rem ---- Give the servers a few seconds, then open the browser ---------
timeout /t 4 /nobreak >nul
start "" "http://localhost:%WEB_PORT%"

echo.
echo MLB Explorer is running.
echo   App:      http://localhost:%WEB_PORT%
echo   API docs: http://localhost:%API_PORT%/docs
echo Close the "MLB Explorer API" and "MLB Explorer Web" windows to stop it.
echo.
timeout /t 8 >nul
endlocal
