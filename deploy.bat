@echo off
REM ==============================================================================
REM Enterprise Banking Data Platform - 1-Click Master Deployment Launcher
REM ==============================================================================
echo ==============================================================================
echo Launching 1-Click Automated GCP Banking Data Platform Deployment...
echo ==============================================================================

python "%~dp0scripts\deploy_all_resources.py" %*
if %ERRORLEVEL% NEQ 0 (
    echo [ERROR] Deployment encountered a failure. Check the logs above.
    exit /b %ERRORLEVEL%
)

echo.
echo ==============================================================================
echo ALL PLATFORM SERVICES DEPLOYED AND VERIFIED SUCCESSFULLY!
echo ==============================================================================
pause
