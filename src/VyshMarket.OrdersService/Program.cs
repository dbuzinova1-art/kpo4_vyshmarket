using Microsoft.OpenApi.Models;
using VyshMarket.OrdersService;
using VyshMarket.Shared;

var builder = WebApplication.CreateBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("OrdersDb")
    ?? throw new InvalidOperationException("Не задана строка подключения ConnectionStrings:OrdersDb.");

var rabbitOptions = builder.Configuration.GetSection("RabbitMq").Get<RabbitMqOptions>() ?? new RabbitMqOptions();

builder.Services.AddSingleton(rabbitOptions);
builder.Services.AddSingleton<IOrderStore>(_ => new PostgresOrderStore(connectionString));
builder.Services.AddSingleton<OrderCommandService>();
builder.Services.AddSingleton<IMessagePublisher, RabbitMqPublisher>();

builder.Services.AddHostedService<OrderOutboxPublisherWorker>();
builder.Services.AddHostedService<PaymentResultConsumerWorker>();

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    options.SwaggerDoc("v1", new OpenApiInfo
    {
        Title = "ВышМаркет — Orders Service",
        Version = "v1",
        Description = "Микросервис заказов: создание заказа (Transactional Outbox), список заказов и просмотр статуса."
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
            "INVALID_REQUEST_BODY", "orders-service", "Некорректный формат тела запроса.", ex.Message, DateTime.UtcNow));
    }
});

await OrdersSchemaInitializer.EnsureCreatedAsync(connectionString, app.Logger);

app.UseSwagger();
app.UseSwaggerUI();

app.MapGet("/", () => Results.Redirect("/swagger")).ExcludeFromDescription();

app.MapGet("/health/live", () => Results.Ok(new { service = "orders-service", status = "Alive" }))
    .WithTags("Health")
    .WithSummary("Проверка, что процесс Orders Service запущен");

app.MapGet("/health", async (IOrderStore store, CancellationToken ct) =>
{
    var dbOk = await store.CheckHealthAsync(ct);
    var payload = new
    {
        service = "orders-service",
        status = dbOk ? "Healthy" : "Unhealthy",
        database = dbOk ? "Connected" : "Unavailable",
        timestampUtc = DateTime.UtcNow
    };
    return dbOk ? Results.Ok(payload) : Results.Json(payload, statusCode: StatusCodes.Status503ServiceUnavailable);
})
.WithTags("Health")
.WithSummary("Проверка готовности Orders Service (доступность orders_db)");

app.MapPost("/api/orders", async (CreateOrderRequest request, OrderCommandService service, CancellationToken ct) =>
{
    try
    {
        var order = await service.CreateOrderAsync(request, ct);
        return Results.Accepted($"/api/orders/{order.Id}?userId={Uri.EscapeDataString(order.UserId)}", order.ToResponse());
    }
    catch (ArgumentException ex)
    {
        return Results.BadRequest(new ServiceErrorResponse(
            "VALIDATION_ERROR", "orders-service", ex.Message, null, DateTime.UtcNow));
    }
})
.WithName("CreateOrder")
.WithTags("Orders")
.WithSummary("Создать заказ и асинхронно запустить оплату через Transactional Outbox")
.Produces<OrderResponse>(StatusCodes.Status202Accepted)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest);

app.MapGet("/api/orders", async (string? userId, IOrderStore store, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(userId))
    {
        return Results.BadRequest(new ServiceErrorResponse(
            "VALIDATION_ERROR", "orders-service", "Параметр запроса userId обязателен.", null, DateTime.UtcNow));
    }

    var orders = await store.GetOrdersByUserAsync(userId, ct);
    return Results.Ok(orders.Select(o => o.ToResponse()).ToList());
})
.WithName("GetOrders")
.WithTags("Orders")
.WithSummary("Получить список всех заказов пользователя")
.WithDescription("Параметр userId обязателен. При отсутствии или пустом значении возвращается HTTP 400.")
.Produces<List<OrderResponse>>(StatusCodes.Status200OK)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest);

app.MapGet("/api/orders/{orderId:guid}", async (Guid orderId, string? userId, IOrderStore store, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(userId))
    {
        return Results.BadRequest(new ServiceErrorResponse(
            "VALIDATION_ERROR", "orders-service", "Параметр запроса userId обязателен.", null, DateTime.UtcNow));
    }

    var order = await store.GetOrderByIdAsync(orderId, userId, ct);
    if (order is null)
    {
        return Results.NotFound(new ServiceErrorResponse(
            "ORDER_NOT_FOUND",
            "orders-service",
            $"Заказ '{orderId}' для пользователя '{userId}' не найден.",
            null,
            DateTime.UtcNow));
    }

    return Results.Ok(order.ToResponse());
})
.WithName("GetOrderById")
.WithTags("Orders")
.WithSummary("Получить статус конкретного заказа пользователя")
.WithDescription("Параметр userId обязателен. При отсутствии или пустом значении возвращается HTTP 400.")
.Produces<OrderResponse>(StatusCodes.Status200OK)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status404NotFound);

app.Run();
