@echo off
REM ==============================================================================
REM Enterprise Banking Data Platform - 1-Click Master Teardown Launcher
REM ==============================================================================
echo ==============================================================================
echo Launching 1-Click Automated GCP Banking Data Platform Teardown (Stop Billing)...
echo ==============================================================================

python "%~dp0scripts\destroy_all_resources.py" %*
if %ERRORLEVEL% NEQ 0 (
    echo [ERROR] Teardown encountered a failure. Check the logs above.
    exit /b %ERRORLEVEL%
)

echo.
echo ==============================================================================
echo ALL PLATFORM SERVICES DESTROYED - 100%% BILLING HALTED!
echo ==============================================================================
pause
