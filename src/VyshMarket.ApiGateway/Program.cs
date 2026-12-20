using Microsoft.OpenApi.Models;
using VyshMarket.ApiGateway;
using VyshMarket.Shared;

var builder = WebApplication.CreateBuilder(args);

var ordersUrl = builder.Configuration["DownstreamServices:OrdersUrl"] ?? "http://localhost:8081";
var paymentsUrl = builder.Configuration["DownstreamServices:PaymentsUrl"] ?? "http://localhost:8082";

builder.Services.AddHttpClient(DownstreamProxy.OrdersClientName, client =>
{
    client.BaseAddress = new Uri(ordersUrl);
    client.Timeout = TimeSpan.FromSeconds(10);
});

builder.Services.AddHttpClient(DownstreamProxy.PaymentsClientName, client =>
{
    client.BaseAddress = new Uri(paymentsUrl);
    client.Timeout = TimeSpan.FromSeconds(10);
});

builder.Services.AddSingleton<DownstreamProxy>();

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    options.SwaggerDoc("v1", new OpenApiInfo
    {
        Title = "ВышМаркет — API Gateway",
        Version = "v1",
        Description = "Единая точка входа (чистый routing к Orders Service и Payments Service)."
    });

    foreach (var xmlFile in Directory.GetFiles(AppContext.BaseDirectory, "VyshMarket.*.xml"))
        options.IncludeXmlComments(xmlFile);
});

var app = builder.Build();

app.Use(async (context, next) =>
{
    try
    {
        await next();
    }
    catch (BadHttpRequestException ex)
    {
        context.Response.StatusCode = StatusCodes.Status400BadRequest;
        await context.Response.WriteAsJsonAsync(new ServiceErrorResponse(
            "INVALID_REQUEST_BODY", "api-gateway", "Некорректный формат тела запроса.", ex.Message, DateTime.UtcNow));
    }
});

app.UseSwagger();
app.UseSwaggerUI();

app.MapGet("/", () => Results.Redirect("/swagger")).ExcludeFromDescription();

app.MapGet("/health/live", () => Results.Ok(new { service = "api-gateway", status = "Alive" }))
    .WithTags("Health")
    .WithSummary("Проверка, что процесс API Gateway запущен");

app.MapGet("/health", async (DownstreamProxy proxy, CancellationToken ct) =>
{
    var ordersOk = await proxy.CheckHealthAsync(DownstreamProxy.OrdersClientName, ct);
    var paymentsOk = await proxy.CheckHealthAsync(DownstreamProxy.PaymentsClientName, ct);
    var allOk = ordersOk && paymentsOk;

    var payload = new
    {
        service = "api-gateway",
        status = allOk ? "Healthy" : "Degraded",
        downstream = new
        {
            ordersService = ordersOk ? "Healthy" : "Unavailable",
            paymentsService = paymentsOk ? "Healthy" : "Unavailable"
        },
        timestampUtc = DateTime.UtcNow
    };

    return allOk ? Results.Ok(payload) : Results.Json(payload, statusCode: StatusCodes.Status503ServiceUnavailable);
})
.WithTags("Health")
.WithSummary("Агрегированная проверка здоровья API Gateway, Orders Service и Payments Service");

// Маршруты Payments Service

app.MapPost("/api/payments/accounts", (CreateAccountRequest request, DownstreamProxy proxy, CancellationToken ct) =>
    proxy.ForwardPostJsonAsync(
        DownstreamProxy.PaymentsClientName,
        "payments-service",
        "/api/payments/accounts",
        request,
        ct))
.WithName("GatewayCreateAccount")
.WithTags("Payments")
.WithSummary("Открыть счёт пользователя (не более одного счёта на user_id)")
.Produces<AccountBalanceResponse>(StatusCodes.Status201Created)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status409Conflict)
.Produces<ServiceErrorResponse>(StatusCodes.Status503ServiceUnavailable);

app.MapPost("/api/payments/accounts/{userId}/top-up", (
    string userId,
    TopUpAccountRequest request,
    DownstreamProxy proxy,
    CancellationToken ct) =>
    proxy.ForwardPostJsonAsync(
        DownstreamProxy.PaymentsClientName,
        "payments-service",
        $"/api/payments/accounts/{Uri.EscapeDataString(userId)}/top-up",
        request,
        ct))
.WithName("GatewayTopUpAccount")
.WithTags("Payments")
.WithSummary("Пополнить счёт пользователя (CAS)")
.Produces<AccountBalanceResponse>(StatusCodes.Status200OK)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status404NotFound)
.Produces<ServiceErrorResponse>(StatusCodes.Status503ServiceUnavailable);

app.MapGet("/api/payments/accounts/{userId}/balance", (string userId, DownstreamProxy proxy, CancellationToken ct) =>
    proxy.ForwardGetAsync(
        DownstreamProxy.PaymentsClientName,
        "payments-service",
        $"/api/payments/accounts/{Uri.EscapeDataString(userId)}/balance",
        ct))
.WithName("GatewayGetAccountBalance")
.WithTags("Payments")
.WithSummary("Посмотреть баланс и версию счёта пользователя")
.Produces<AccountBalanceResponse>(StatusCodes.Status200OK)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status404NotFound)
.Produces<ServiceErrorResponse>(StatusCodes.Status503ServiceUnavailable);

app.MapGet("/api/payments/accounts/{userId}/transactions", (string userId, DownstreamProxy proxy, CancellationToken ct) =>
    proxy.ForwardGetAsync(
        DownstreamProxy.PaymentsClientName,
        "payments-service",
        $"/api/payments/accounts/{Uri.EscapeDataString(userId)}/transactions",
        ct))
.WithName("GatewayGetAccountTransactions")
.WithTags("Payments")
.WithSummary("Получить журнал операций по счёту пользователя")
.Produces<List<AccountTransactionResponse>>(StatusCodes.Status200OK)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status404NotFound)
.Produces<ServiceErrorResponse>(StatusCodes.Status503ServiceUnavailable);

// Маршруты Orders Service

app.MapPost("/api/orders", (CreateOrderRequest request, DownstreamProxy proxy, CancellationToken ct) =>
    proxy.ForwardPostJsonAsync(
        DownstreamProxy.OrdersClientName,
        "orders-service",
        "/api/orders",
        request,
        ct))
.WithName("GatewayCreateOrder")
.WithTags("Orders")
.WithSummary("Создать заказ и запустить асинхронную оплату")
.Produces<OrderResponse>(StatusCodes.Status202Accepted)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status503ServiceUnavailable);

app.MapGet("/api/orders", (string? userId, DownstreamProxy proxy, CancellationToken ct) =>
{
    var query = string.IsNullOrWhiteSpace(userId) ? string.Empty : $"?userId={Uri.EscapeDataString(userId)}";
    return proxy.ForwardGetAsync(
        DownstreamProxy.OrdersClientName,
        "orders-service",
        $"/api/orders{query}",
        ct);
})
.WithName("GatewayGetOrders")
.WithTags("Orders")
.WithSummary("Получить список заказов пользователя")
.WithDescription("Параметр userId обязателен. При отсутствии или пустом значении возвращается HTTP 400.")
.Produces<List<OrderResponse>>(StatusCodes.Status200OK)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status503ServiceUnavailable);

app.MapGet("/api/orders/{orderId:guid}", (Guid orderId, string? userId, DownstreamProxy proxy, CancellationToken ct) =>
{
    var query = string.IsNullOrWhiteSpace(userId) ? string.Empty : $"?userId={Uri.EscapeDataString(userId)}";
    return proxy.ForwardGetAsync(
        DownstreamProxy.OrdersClientName,
        "orders-service",
        $"/api/orders/{orderId}{query}",
        ct);
})
.WithName("GatewayGetOrderById")
.WithTags("Orders")
.WithSummary("Посмотреть статус конкретного заказа пользователя")
.WithDescription("Параметр userId обязателен. При отсутствии или пустом значении возвращается HTTP 400.")
.Produces<OrderResponse>(StatusCodes.Status200OK)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status404NotFound)
.Produces<ServiceErrorResponse>(StatusCodes.Status503ServiceUnavailable);

app.Run();
