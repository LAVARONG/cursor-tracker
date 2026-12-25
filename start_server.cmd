@echo off
rem 启动 Cursor 用量监控面板： http://127.0.0.1:8765/
cd /d "%~dp0"
where python >nul 2>nul
if %errorlevel%==0 (
  python "%~dp0server.py" --port 8765
) else (
  py -3 "%~dp0server.py" --port 8765
)
pause
