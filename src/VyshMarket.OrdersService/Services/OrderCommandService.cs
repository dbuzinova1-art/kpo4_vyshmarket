using System.Text.Json;
using VyshMarket.Shared;

namespace VyshMarket.OrdersService;

/// <summary>
/// Сервис создания заказов: формирует Order (NEW) и OutboxMessage и сохраняет их атомарно.
/// Вынесен из Program.cs, чтобы логику можно было напрямую покрыть юнит-тестами.
/// </summary>
public sealed class OrderCommandService
{
    private readonly IOrderStore _store;

    public OrderCommandService(IOrderStore store)
    {
        _store = store;
    }

    public async Task<Order> CreateOrderAsync(CreateOrderRequest request, CancellationToken ct = default)
    {
        var now = DateTime.UtcNow;
        var order = Order.CreateNew(request.UserId, request.Amount, request.Description, now);

        var messageId = Guid.NewGuid();
        var paymentTask = new OrderPaymentRequestedMessage(
            messageId,
            order.Id,
            order.UserId,
            order.Amount,
            order.Description,
            now);

        var outboxMessage = new OutboxMessage(
            messageId,
            QueueNames.PaymentRequestedRoutingKey,
            JsonSerializer.Serialize(paymentTask),
            now,
            Attempts: 0);

        await _store.CreateOrderWithOutboxAsync(order, outboxMessage, ct);
        return order;
    }
}
