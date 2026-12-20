FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src

COPY Directory.Build.props ./
COPY src/VyshMarket.Shared/VyshMarket.Shared.csproj src/VyshMarket.Shared/
COPY src/VyshMarket.OrdersService/VyshMarket.OrdersService.csproj src/VyshMarket.OrdersService/
RUN dotnet restore src/VyshMarket.OrdersService/VyshMarket.OrdersService.csproj

COPY src/VyshMarket.Shared/ src/VyshMarket.Shared/
COPY src/VyshMarket.OrdersService/ src/VyshMarket.OrdersService/
RUN dotnet publish src/VyshMarket.OrdersService/VyshMarket.OrdersService.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:8.0 AS runtime
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/publish .
ENV ASPNETCORE_URLS=http://+:8081
EXPOSE 8081
ENTRYPOINT ["dotnet", "VyshMarket.OrdersService.dll"]
