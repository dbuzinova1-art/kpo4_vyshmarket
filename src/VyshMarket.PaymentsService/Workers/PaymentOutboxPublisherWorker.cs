using VyshMarket.Shared;

namespace VyshMarket.PaymentsService;

/// <summary>
/// Шаг 5 (Transactional Outbox — часть 2): асинхронно отправляет события результата оплаты
/// из outbox_messages в RabbitMQ с подтверждением (at-least-once).
/// Размер пачки ограничен (5 шт. при аренде 30 с), чтобы публикация с таймаутом подтверждения 5 с
/// укладывалась в срок аренды.
/// </summary>
public sealed class PaymentOutboxPublisherWorker : BackgroundService
{
    private const int BatchSize = 5;
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(300);
    private static readonly TimeSpan LeaseDuration = TimeSpan.FromSeconds(30);

    private readonly IPaymentStore _store;
    private readonly IMessagePublisher _publisher;
    private readonly ILogger<PaymentOutboxPublisherWorker> _logger;

    public PaymentOutboxPublisherWorker(
        IPaymentStore store,
        IMessagePublisher publisher,
        ILogger<PaymentOutboxPublisherWorker> logger)
    {
        _store = store;
        _publisher = publisher;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var processed = await PublishBatchOnceAsync(stoppingToken);
                if (processed == 0)
                    await Task.Delay(PollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Ошибка в цикле Outbox Publisher Payments Service, повторим через 2 с.");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }

    public async Task<int> PublishBatchOnceAsync(CancellationToken ct = default)
    {
        var messages = await _store.ClaimPendingOutboxAsync(batchSize: BatchSize, LeaseDuration, ct);
        foreach (var message in messages)
        {
            try
            {
                _publisher.Publish(message.RoutingKey, message.Id, message.Payload);
                await _store.MarkOutboxPublishedAsync(message.Id, DateTime.UtcNow, ct);
                _logger.LogInformation("Outbox Payments: событие {MessageId} отправлено в очередь {RoutingKey}.",
                    message.Id, message.RoutingKey);
            }
            catch (Exception ex)
            {
                var backoffSeconds = Math.Min(30, Math.Pow(2, Math.Min(message.Attempts, 5)));
                var nextRetry = DateTime.UtcNow.AddSeconds(backoffSeconds);
                await _store.RecordOutboxFailureAsync(message.Id, ex.Message, nextRetry, ct);
                _logger.LogWarning(ex, "Outbox Payments: не удалось отправить {MessageId}, повтор после {NextRetry:O}.",
                    message.Id, nextRetry);
            }
        }

        return messages.Count;
    }
}
