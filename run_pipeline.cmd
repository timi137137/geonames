@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo ==========================================
echo   GeoLite2 流水线 - 手动执行
echo   仓库: %CD%
echo   参数: %*
echo ==========================================
py -3 "scripts\pipeline.py" %*
set RC=%ERRORLEVEL%
echo.
echo 退出码: %RC%
echo 产物目录: %CD%\dist
pause
exit /b %RC%
