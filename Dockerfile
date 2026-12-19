FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY src/MeridianLedger.Core/MeridianLedger.Core.csproj src/MeridianLedger.Core/
COPY src/MeridianLedger.Infrastructure/MeridianLedger.Infrastructure.csproj src/MeridianLedger.Infrastructure/
COPY src/MeridianLedger.Api/MeridianLedger.Api.csproj src/MeridianLedger.Api/
COPY src/MeridianLedger.Relay/MeridianLedger.Relay.csproj src/MeridianLedger.Relay/
RUN dotnet restore src/MeridianLedger.Api/MeridianLedger.Api.csproj && dotnet restore src/MeridianLedger.Relay/MeridianLedger.Relay.csproj

COPY src/ src/
RUN dotnet publish src/MeridianLedger.Api/MeridianLedger.Api.csproj -c Release -o /app/api --no-restore && \
    dotnet publish src/MeridianLedger.Relay/MeridianLedger.Relay.csproj -c Release -o /app/relay --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app
COPY --from=build /app/api ./api
COPY --from=build /app/relay ./relay
ENV ASPNETCORE_URLS=http://+:8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "/app/api/MeridianLedger.Api.dll", "--no-browser"]
