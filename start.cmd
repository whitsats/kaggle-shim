@echo off
REM Start the Kaggle Model Proxy shim (no window).
setlocal
set HERE=%~dp0
cd /d "%HERE%"
powershell -NoProfile -ExecutionPolicy Bypass -Command "$p = Get-NetTCPConnection -LocalPort 7871 -State Listen -ErrorAction SilentlyContinue; if ($p) { Write-Host 'already running'; exit 0 }; Start-Process -FilePath 'python' -ArgumentList '-u','shim.py' -WorkingDirectory '%HERE%' -WindowStyle Hidden -RedirectStandardOutput '%HERE%stdout.log' -RedirectStandardError '%HERE%stderr.log'; Write-Host 'kaggle shim started'"
endlocal
