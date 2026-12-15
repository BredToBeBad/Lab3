@echo off
cd /d "%~dp0"
where cl >nul 2>nul
if errorlevel 1 (
    echo Open x64 Native Tools Command Prompt for VS first.
    exit /b 1
)
cl /nologo /std:c++17 /EHsc /utf-8 /W4 /Fe:Lab3.exe main.cpp /link ws2_32.lib
if errorlevel 1 exit /b 1
echo Build OK: Lab3.exe
