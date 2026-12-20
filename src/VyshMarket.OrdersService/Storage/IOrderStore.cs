using VyshMarket.Shared;

namespace VyshMarket.OrdersService;

/// <summary>
/// Порт хранилища заказов и таблицы Transactional Outbox.
/// </summary>
public interface IOrderStore
{
    /// <summary>
    /// Transactional Outbox (часть 1): сохраняет заказ и задачу на оплату в одной транзакции.
    /// </summary>
    Task CreateOrderWithOutboxAsync(Order order, OutboxMessage outboxMessage, CancellationToken ct = default);

    Task<IReadOnlyList<Order>> GetOrdersByUserAsync(string userId, CancellationToken ct = default);

    Task<Order?> GetOrderByIdAsync(Guid orderId, string userId, CancellationToken ct = default);

    /// <summary>
    /// Забирает пачку неопубликованных сообщений Outbox с временной арендой (lease),
    /// чтобы не держать транзакцию БД открытой во время сетевой отправки в RabbitMQ.
    /// </summary>
    Task<IReadOnlyList<OutboxMessage>> ClaimPendingOutboxAsync(int batchSize, TimeSpan leaseDuration, CancellationToken ct = default);

    Task MarkOutboxPublishedAsync(Guid messageId, DateTime publishedAtUtc, CancellationToken ct = default);

    Task RecordOutboxFailureAsync(Guid messageId, string error, DateTime nextRetryAtUtc, CancellationToken ct = default);

    /// <summary>
    /// Идемпотентное обновление статуса заказа по событию из Payments Service.
    /// Обновляет строку только если текущий статус ещё NEW.
    /// </summary>
    Task<bool> ApplyPaymentResultAsync(PaymentResultMessage result, CancellationToken ct = default);

    Task<bool> CheckHealthAsync(CancellationToken ct = default);
}
