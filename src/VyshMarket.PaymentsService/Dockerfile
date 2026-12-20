FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src

COPY Directory.Build.props ./
COPY src/VyshMarket.Shared/VyshMarket.Shared.csproj src/VyshMarket.Shared/
COPY src/VyshMarket.PaymentsService/VyshMarket.PaymentsService.csproj src/VyshMarket.PaymentsService/
RUN dotnet restore src/VyshMarket.PaymentsService/VyshMarket.PaymentsService.csproj

COPY src/VyshMarket.Shared/ src/VyshMarket.Shared/
COPY src/VyshMarket.PaymentsService/ src/VyshMarket.PaymentsService/
RUN dotnet publish src/VyshMarket.PaymentsService/VyshMarket.PaymentsService.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:8.0 AS runtime
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/publish .
ENV ASPNETCORE_URLS=http://+:8082
EXPOSE 8082
ENTRYPOINT ["dotnet", "VyshMarket.PaymentsService.dll"]
