using VyshMarket.OrdersService;
using VyshMarket.Shared;

namespace VyshMarket.Tests;

/// <summary>
/// Потокобезопасный in-memory двойник IOrderStore для быстрых xUnit-тестов без Postgres.
/// </summary>
internal sealed class InMemoryOrderStore : IOrderStore
{
    private readonly object _sync = new();
    private readonly Dictionary<Guid, Order> _orders = new();
    private readonly Dictionary<Guid, OutboxEntry> _outbox = new();

    public sealed class OutboxEntry
    {
        public OutboxEntry(OutboxMessage message) => Message = message;
        public OutboxMessage Message { get; set; }
        public DateTime? PublishedAtUtc { get; set; }
        public DateTime? LockedUntilUtc { get; set; }
        public string? LastError { get; set; }
    }

    public IReadOnlyList<OutboxEntry> OutboxSnapshot
    {
        get { lock (_sync) { return _outbox.Values.ToList(); } }
    }

    public Task CreateOrderWithOutboxAsync(Order order, OutboxMessage outboxMessage, CancellationToken ct = default)
    {
        lock (_sync)
        {
            _orders[order.Id] = order;
            _outbox[outboxMessage.Id] = new OutboxEntry(outboxMessage);
        }
        return Task.CompletedTask;
    }

    public Task<IReadOnlyList<Order>> GetOrdersByUserAsync(string userId, CancellationToken ct = default)
    {
        lock (_sync)
        {
            IReadOnlyList<Order> list = _orders.Values
                .Where(o => o.UserId == userId.Trim())
                .OrderByDescending(o => o.CreatedAtUtc)
                .ToList();
            return Task.FromResult(list);
        }
    }

    public Task<Order?> GetOrderByIdAsync(Guid orderId, string userId, CancellationToken ct = default)
    {
        lock (_sync)
        {
            if (_orders.TryGetValue(orderId, out var order) && order.UserId == userId.Trim())
                return Task.FromResult<Order?>(order);
            return Task.FromResult<Order?>(null);
        }
    }

    public Task<IReadOnlyList<OutboxMessage>> ClaimPendingOutboxAsync(
        int batchSize, TimeSpan leaseDuration, CancellationToken ct = default)
    {
        var now = DateTime.UtcNow;
        lock (_sync)
        {
            var claimed = _outbox.Values
                .Where(e => e.PublishedAtUtc is null && (e.LockedUntilUtc is null || e.LockedUntilUtc <= now))
                .OrderBy(e => e.Message.CreatedAtUtc)
                .Take(batchSize)
                .ToList();

            foreach (var entry in claimed)
                entry.LockedUntilUtc = now.Add(leaseDuration);

            IReadOnlyList<OutboxMessage> result = claimed.Select(e => e.Message).ToList();
            return Task.FromResult(result);
        }
    }

    public Task MarkOutboxPublishedAsync(Guid messageId, DateTime publishedAtUtc, CancellationToken ct = default)
    {
        lock (_sync)
        {
            if (_outbox.TryGetValue(messageId, out var entry))
            {
                entry.PublishedAtUtc = publishedAtUtc;
                entry.LockedUntilUtc = null;
                entry.LastError = null;
            }
        }
        return Task.CompletedTask;
    }

    public Task RecordOutboxFailureAsync(Guid messageId, string error, DateTime nextRetryAtUtc, CancellationToken ct = default)
    {
        lock (_sync)
        {
            if (_outbox.TryGetValue(messageId, out var entry) && entry.PublishedAtUtc is null)
            {
                entry.Message = entry.Message with { Attempts = entry.Message.Attempts + 1 };
                entry.LastError = error;
                entry.LockedUntilUtc = nextRetryAtUtc;
            }
        }
        return Task.CompletedTask;
    }

    public Task<bool> ApplyPaymentResultAsync(PaymentResultMessage result, CancellationToken ct = default)
    {
        lock (_sync)
        {
            if (!_orders.TryGetValue(result.OrderId, out var current))
                return Task.FromResult(false);

            // Проверяем принадлежность заказа пользователю и конечный автомат (менять можно только NEW).
            if (!string.Equals(current.UserId, result.UserId.Trim(), StringComparison.Ordinal))
                return Task.FromResult(false);

            if (current.Status != OrderStatus.New)
                return Task.FromResult(false);

            var nextStatus = result.Succeeded ? OrderStatus.Finished : OrderStatus.Cancelled;
            var reason = result.Succeeded ? null : result.FailureReason?.Trim();
            _orders[result.OrderId] = new Order(
                current.Id,
                current.UserId,
                current.Amount,
                current.Description,
                nextStatus,
                reason,
                current.CreatedAtUtc,
                DateTime.UtcNow);

            return Task.FromResult(true);
        }
    }

    public Task<bool> CheckHealthAsync(CancellationToken ct = default) => Task.FromResult(true);
}
