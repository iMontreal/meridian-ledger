@echo off
setlocal
dotnet run --project "%~dp0src\MeridianLedger.Api\MeridianLedger.Api.csproj" -c Release
endlocal
