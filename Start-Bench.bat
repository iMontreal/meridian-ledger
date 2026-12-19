@echo off
setlocal
dotnet run --project "%~dp0src\MeridianLedger.Bench\MeridianLedger.Bench.csproj" -c Release -- http://127.0.0.1:5155 400 16
pause
endlocal
