@echo off
setlocal
chcp 65001 >nul

set "QUIET=0"
if /i "%~1"=="--quiet" set "QUIET=1"

net session >nul 2>&1
if errorlevel 1 (
    echo [INFO] Please right-click setup_firewall.bat and choose "Run as administrator".
    if "%QUIET%"=="0" pause
    exit /b 1
)

echo Adding Windows Firewall inbound rules for LAN Render Worker (Private network)...
netsh advfirewall firewall delete rule name="LAN Render Worker UDP 45871" >nul 2>&1
netsh advfirewall firewall delete rule name="LAN Render Worker TCP 45872" >nul 2>&1

netsh advfirewall firewall add rule name="LAN Render Worker UDP 45871" dir=in action=allow protocol=UDP localport=45871 profile=private >nul
if errorlevel 1 goto :fail

netsh advfirewall firewall add rule name="LAN Render Worker TCP 45872" dir=in action=allow protocol=TCP localport=45872 profile=private >nul
if errorlevel 1 goto :fail

echo [OK] Firewall rules added for UDP 45871 (discovery) and TCP 45872 (HTTP API).
if "%QUIET%"=="0" pause
exit /b 0

:fail
echo [ERROR] Failed to configure Windows Firewall rules.
if "%QUIET%"=="0" pause
exit /b 1
