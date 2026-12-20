namespace VyshMarket.OrdersService;

/// <summary>
/// Запись таблицы Transactional Outbox в Orders Service.
/// Создаётся в одной транзакции с заказом, а затем публикуется фоновым воркером.
/// </summary>
public sealed record OutboxMessage(
    Guid Id,
    string RoutingKey,
    string Payload,
    DateTime CreatedAtUtc,
    int Attempts);
