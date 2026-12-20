namespace VyshMarket.PaymentsService;

/// <summary>
/// Запись таблицы Transactional Inbox в Payments Service.
/// </summary>
public sealed record InboxMessage(
    Guid MessageId,
    Guid OrderId,
    string Payload,
    DateTime ReceivedAtUtc,
    int Attempts);

/// <summary>
/// Запись таблицы Transactional Outbox в Payments Service (событие статуса оплаты для Orders Service).
/// </summary>
public sealed record PaymentOutboxMessage(
    Guid Id,
    string RoutingKey,
    string Payload,
    DateTime CreatedAtUtc,
    int Attempts);
