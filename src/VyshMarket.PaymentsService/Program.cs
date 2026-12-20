using Microsoft.OpenApi.Models;
using VyshMarket.PaymentsService;
using VyshMarket.Shared;

var builder = WebApplication.CreateBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("PaymentsDb")
    ?? throw new InvalidOperationException("Не задана строка подключения ConnectionStrings:PaymentsDb.");

var rabbitOptions = builder.Configuration.GetSection("RabbitMq").Get<RabbitMqOptions>() ?? new RabbitMqOptions();

builder.Services.AddSingleton(rabbitOptions);
builder.Services.AddSingleton<IPaymentStore>(_ => new PostgresPaymentStore(connectionString));
builder.Services.AddSingleton<PaymentCommandProcessor>();
builder.Services.AddSingleton<IMessagePublisher, RabbitMqPublisher>();

builder.Services.AddHostedService<OrderPaymentConsumerWorker>();
builder.Services.AddHostedService<PaymentInboxProcessorWorker>();
builder.Services.AddHostedService<PaymentOutboxPublisherWorker>();

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    options.SwaggerDoc("v1", new OpenApiInfo
    {
        Title = "ВышМаркет — Payments Service",
        Version = "v1",
        Description = "Микросервис оплат: счета пользователей, CAS-пополнение, Transactional Inbox/Outbox."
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
            "INVALID_REQUEST_BODY", "payments-service", "Некорректный формат тела запроса.", ex.Message, DateTime.UtcNow));
    }
});

await PaymentsSchemaInitializer.EnsureCreatedAsync(connectionString, app.Logger);

app.UseSwagger();
app.UseSwaggerUI();

app.MapGet("/", () => Results.Redirect("/swagger")).ExcludeFromDescription();

app.MapGet("/health/live", () => Results.Ok(new { service = "payments-service", status = "Alive" }))
    .WithTags("Health")
    .WithSummary("Проверка, что процесс Payments Service запущен");

app.MapGet("/health", async (IPaymentStore store, CancellationToken ct) =>
{
    var dbOk = await store.CheckHealthAsync(ct);
    var payload = new
    {
        service = "payments-service",
        status = dbOk ? "Healthy" : "Unhealthy",
        database = dbOk ? "Connected" : "Unavailable",
        timestampUtc = DateTime.UtcNow
    };
    return dbOk ? Results.Ok(payload) : Results.Json(payload, statusCode: StatusCodes.Status503ServiceUnavailable);
})
.WithTags("Health")
.WithSummary("Проверка готовности Payments Service (доступность payments_db)");

app.MapPost("/api/payments/accounts", async (CreateAccountRequest request, PaymentCommandProcessor processor, CancellationToken ct) =>
{
    try
    {
        var account = await processor.CreateAccountAsync(request.UserId, ct);
        return Results.Created($"/api/payments/accounts/{Uri.EscapeDataString(account.UserId)}/balance", account.ToResponse());
    }
    catch (ArgumentException ex)
    {
        return Results.BadRequest(new ServiceErrorResponse(
            "VALIDATION_ERROR", "payments-service", ex.Message, null, DateTime.UtcNow));
    }
    catch (AccountAlreadyExistsException ex)
    {
        return Results.Conflict(new ServiceErrorResponse(
            "ACCOUNT_ALREADY_EXISTS", "payments-service", ex.Message, null, DateTime.UtcNow));
    }
})
.WithName("CreateAccount")
.WithTags("Payments")
.WithSummary("Создать счёт пользователя (не более одного счёта на user_id)")
.Produces<AccountBalanceResponse>(StatusCodes.Status201Created)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status409Conflict);

app.MapPost("/api/payments/accounts/{userId}/top-up", async (
    string userId,
    TopUpAccountRequest request,
    PaymentCommandProcessor processor,
    HttpContext httpContext,
    CancellationToken ct) =>
{
    try
    {
        var updated = await processor.TopUpAsync(userId, request.Amount, ct);
        return Results.Ok(updated.ToResponse());
    }
    catch (ArgumentException ex)
    {
        return Results.BadRequest(new ServiceErrorResponse(
            "VALIDATION_ERROR", "payments-service", ex.Message, null, DateTime.UtcNow));
    }
    catch (AccountNotFoundException ex)
    {
        return Results.NotFound(new ServiceErrorResponse(
            "ACCOUNT_NOT_FOUND", "payments-service", ex.Message, null, DateTime.UtcNow));
    }
    catch (CasRetryLimitExceededException ex)
    {
        httpContext.Response.Headers.RetryAfter = "1";
        return Results.Json(
            new ServiceErrorResponse("ACCOUNT_BUSY", "payments-service", ex.Message, null, DateTime.UtcNow),
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }
})
.WithName("TopUpAccount")
.WithTags("Payments")
.WithSummary("Пополнить счёт пользователя через атомарный Compare-And-Swap (CAS)")
.Produces<AccountBalanceResponse>(StatusCodes.Status200OK)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status404NotFound)
.Produces<ServiceErrorResponse>(StatusCodes.Status503ServiceUnavailable);

app.MapGet("/api/payments/accounts/{userId}/balance", async (string userId, IPaymentStore store, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(userId))
    {
        return Results.BadRequest(new ServiceErrorResponse(
            "VALIDATION_ERROR", "payments-service", "user_id обязателен.", null, DateTime.UtcNow));
    }

    var account = await store.GetAccountAsync(userId, ct);
    if (account is null)
    {
        return Results.NotFound(new ServiceErrorResponse(
            "ACCOUNT_NOT_FOUND", "payments-service", $"Счёт для пользователя '{userId}' не найден.", null, DateTime.UtcNow));
    }

    return Results.Ok(account.ToResponse());
})
.WithName("GetAccountBalance")
.WithTags("Payments")
.WithSummary("Получить текущий баланс и версию CAS счёта пользователя")
.Produces<AccountBalanceResponse>(StatusCodes.Status200OK)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status404NotFound);

app.MapGet("/api/payments/accounts/{userId}/transactions", async (string userId, IPaymentStore store, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(userId))
    {
        return Results.BadRequest(new ServiceErrorResponse(
            "VALIDATION_ERROR", "payments-service", "user_id обязателен.", null, DateTime.UtcNow));
    }

    var account = await store.GetAccountAsync(userId, ct);
    if (account is null)
    {
        return Results.NotFound(new ServiceErrorResponse(
            "ACCOUNT_NOT_FOUND", "payments-service", $"Счёт для пользователя '{userId}' не найден.", null, DateTime.UtcNow));
    }

    var items = await store.GetTransactionsAsync(userId, ct);
    return Results.Ok(items.Select(t => t.ToResponse()).ToList());
})
.WithName("GetAccountTransactions")
.WithTags("Payments")
.WithSummary("Получить журнал пополнений и списаний по счёту пользователя")
.Produces<List<AccountTransactionResponse>>(StatusCodes.Status200OK)
.Produces<ServiceErrorResponse>(StatusCodes.Status400BadRequest)
.Produces<ServiceErrorResponse>(StatusCodes.Status404NotFound);

app.Run();
