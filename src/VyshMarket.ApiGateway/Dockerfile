FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src

COPY Directory.Build.props ./
COPY src/VyshMarket.Shared/VyshMarket.Shared.csproj src/VyshMarket.Shared/
COPY src/VyshMarket.ApiGateway/VyshMarket.ApiGateway.csproj src/VyshMarket.ApiGateway/
RUN dotnet restore src/VyshMarket.ApiGateway/VyshMarket.ApiGateway.csproj

COPY src/VyshMarket.Shared/ src/VyshMarket.Shared/
COPY src/VyshMarket.ApiGateway/ src/VyshMarket.ApiGateway/
RUN dotnet publish src/VyshMarket.ApiGateway/VyshMarket.ApiGateway.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:8.0 AS runtime
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/publish .
ENV ASPNETCORE_URLS=http://+:8080
EXPOSE 8080
ENTRYPOINT ["dotnet", "VyshMarket.ApiGateway.dll"]
