namespace VyshMarket.Shared;

/// <summary>
/// Статусы заказа строго по ТЗ: NEW -> FINISHED или CANCELLED.
/// </summary>
public static class OrderStatus
{
    public const string New = "NEW";
    public const string Finished = "FINISHED";
    public const string Cancelled = "CANCELLED";
}

/// <summary>
/// Запрос на создание заказа. Списание денег запускается асинхронно.
/// </summary>
public sealed record CreateOrderRequest(
    string UserId,
    decimal Amount,
    string Description);

/// <summary>
/// Ответ с данными заказа.
/// </summary>
public sealed record OrderResponse(
    Guid Id,
    string UserId,
    decimal Amount,
    string Description,
    string Status,
    string? FailureReason,
    DateTime CreatedAtUtc,
    DateTime UpdatedAtUtc);
