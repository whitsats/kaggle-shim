@echo off
REM Stop the Kaggle Model Proxy shim.
powershell -NoProfile -ExecutionPolicy Bypass -Command "Get-CimInstance Win32_Process -Filter ""Name='python.exe'"" | Where-Object { $_.CommandLine -like '*kaggle-shim*shim.py*' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force; Write-Host ('killed pid ' + $_.ProcessId) }"
