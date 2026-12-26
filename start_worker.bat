@echo off
setlocal EnableExtensions
chcp 65001 >nul
set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
title LAN Render Worker

echo ====================================================================
echo   Universal LAN Render Worker - Setup and Launch
echo ====================================================================

rem --- [1/4] Check Python 3.9+ ---
set "SYS_PY="
call :find_python
if defined SYS_PY goto :python_ok

echo [1/4] Python 3.9+ not found. Attempting automatic install via winget...
where winget >nul 2>&1
if errorlevel 1 (
    echo [ERROR] winget not found. Please install Python 3.11+ manually from https://www.python.org/
    echo         Make sure to check "Add Python to PATH" during installation.
    pause
    exit /b 1
)
winget install -e --id Python.Python.3.11 --accept-package-agreements --accept-source-agreements
call :refresh_path
call :find_python
if not defined SYS_PY (
    echo [ERROR] Python installed, but PATH needs a terminal restart. Please re-run start_worker.bat.
    pause
    exit /b 1
)

:python_ok
set "PY_VER=unknown"
for /f "tokens=2" %%V in ('""%SYS_PY%" --version 2>&1"') do set "PY_VER=%%V"
echo [1/4] Python %PY_VER% : OK

rem --- [2/4] Check FFmpeg ---
where ffmpeg >nul 2>&1
if not errorlevel 1 goto :ffmpeg_ok

echo [2/4] FFmpeg not found. Attempting automatic install via winget...
where winget >nul 2>&1
if errorlevel 1 (
    echo [ERROR] winget not found. Install FFmpeg manually and add bin\ to PATH: https://www.gyan.dev/ffmpeg/builds/
    pause
    exit /b 1
)
winget install -e --id Gyan.FFmpeg --accept-package-agreements --accept-source-agreements
call :refresh_path
where ffmpeg >nul 2>&1
if errorlevel 1 (
    echo [ERROR] FFmpeg installed, but PATH needs a terminal restart. Please re-run start_worker.bat.
    pause
    exit /b 1
)

:ffmpeg_ok
echo [2/4] FFmpeg : OK

rem --- [3/4] Check isolated Python environment (numpy + Pillow for Python render jobs) ---
set "VENV_DIR=%USERPROFILE%\.lan_render_cache\venv"
set "VENV_PY=%VENV_DIR%\Scripts\python.exe"

if not exist "%VENV_PY%" (
    echo [3/4] Creating local worker environment in "%VENV_DIR%"...
    "%SYS_PY%" -m venv --system-site-packages "%VENV_DIR%"
    if errorlevel 1 (
        echo [WARN] Could not create venv; using system Python directly.
        set "VENV_PY=%SYS_PY%"
    )
)

"%VENV_PY%" -c "import numpy, PIL" >nul 2>&1
if errorlevel 1 (
    echo [3/4] Installing numpy and pillow into worker environment...
    "%VENV_PY%" -m pip install --disable-pip-version-check --quiet numpy pillow
    if errorlevel 1 (
        echo [WARN] Optional packages numpy/pillow not installed ^(offline?^). FFmpeg jobs will still work!
    ) else (
        echo [3/4] Worker Python environment ^(numpy, Pillow^) : OK
    )
) else (
    echo [3/4] Worker Python environment ^(numpy, Pillow^) : OK
)

rem --- [4/4] Check Windows Firewall rules (UDP 45871 + TCP 45872) ---
set "FW_OK=1"
netsh advfirewall firewall show rule name="LAN Render Worker UDP 45871" >nul 2>&1
if errorlevel 1 set "FW_OK=0"
netsh advfirewall firewall show rule name="LAN Render Worker TCP 45872" >nul 2>&1
if errorlevel 1 set "FW_OK=0"

if "%FW_OK%"=="1" (
    echo [4/4] Windows Firewall ^(UDP 45871, TCP 45872^) : OK
    goto :start_server
)

set "NO_UAC=0"
echo %* | findstr /i /c:"--check-only" /c:"--skip-firewall" >nul 2>&1
if not errorlevel 1 set "NO_UAC=1"

if "%NO_UAC%"=="1" (
    echo [4/4] Windows Firewall ^(UDP 45871, TCP 45872^) : NOT CONFIGURED ^(skipped UAC in check mode^)
    goto :start_server
)

echo [4/4] Windows Firewall rules not found. Configuring automatically...
net session >nul 2>&1
if not errorlevel 1 (
    call "%~dp0setup_firewall.bat" --quiet
) else (
    echo       Requesting administrator approval ^(UAC^) to open LAN ports 45871/45872...
    powershell -NoProfile -Command "try { Start-Process -FilePath 'cmd.exe' -ArgumentList '/c \"\"%~dp0setup_firewall.bat\" --quiet\"' -Verb RunAs -Wait } catch { exit 1 }" >nul 2>&1
)

set "FW_OK=1"
netsh advfirewall firewall show rule name="LAN Render Worker UDP 45871" >nul 2>&1
if errorlevel 1 set "FW_OK=0"
netsh advfirewall firewall show rule name="LAN Render Worker TCP 45872" >nul 2>&1
if errorlevel 1 set "FW_OK=0"

if "%FW_OK%"=="1" (
    echo [4/4] Windows Firewall ^(UDP 45871, TCP 45872^) : OK
) else (
    echo [WARN] Firewall rules were not added. Allow Python in the Windows Defender popup if prompted.
)

:start_server
echo.
"%VENV_PY%" "%~dp0worker.py" %*
set "RC=%ERRORLEVEL%"
if not "%RC%"=="0" (
    echo.
    echo [EXIT] Worker stopped with code %RC%.
    pause
)
exit /b %RC%

:find_python
for %%C in (python py) do (
    where %%C >nul 2>&1
    if not errorlevel 1 (
        %%C -c "import sys; raise SystemExit(0 if sys.version_info >= (3,9) else 1)" >nul 2>&1
        if not errorlevel 1 (
            for /f "delims=" %%E in ('%%C -c "import sys; print(sys.executable)"') do (
                set "SYS_PY=%%E"
                goto :eof
            )
        )
    )
)
goto :eof

:refresh_path
for /f "usebackq delims=" %%P in (`powershell -NoProfile -Command "[Environment]::GetEnvironmentVariable('Path','Machine') + ';' + [Environment]::GetEnvironmentVariable('Path','User')"`) do set "PATH=%%P"
goto :eof
