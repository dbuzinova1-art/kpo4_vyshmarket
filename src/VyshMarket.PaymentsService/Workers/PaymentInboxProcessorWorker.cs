namespace VyshMarket.PaymentsService;

/// <summary>
/// Шаг 4 (Transactional Inbox — часть 2 + Transactional Outbox — часть 1):
/// забирает задачи из inbox_messages, выполняет CAS-списание и в одной транзакции
/// записывает результат оплаты в таблицу outbox_messages.
/// </summary>
public sealed class PaymentInboxProcessorWorker : BackgroundService
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(250);
    private static readonly TimeSpan LeaseDuration = TimeSpan.FromSeconds(30);

    private readonly IPaymentStore _store;
    private readonly PaymentCommandProcessor _processor;
    private readonly ILogger<PaymentInboxProcessorWorker> _logger;

    public PaymentInboxProcessorWorker(
        IPaymentStore store,
        PaymentCommandProcessor processor,
        ILogger<PaymentInboxProcessorWorker> logger)
    {
        _store = store;
        _processor = processor;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var processed = await ProcessBatchOnceAsync(stoppingToken);
                if (processed == 0)
                    await Task.Delay(PollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Ошибка в цикле Inbox Processor Payments Service, повторим через 2 с.");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }

    public async Task<int> ProcessBatchOnceAsync(CancellationToken ct = default)
    {
        var messages = await _store.ClaimPendingInboxAsync(batchSize: 20, LeaseDuration, ct);
        foreach (var message in messages)
        {
            try
            {
                var outcome = await _processor.ProcessInboxMessageAsync(message, ct);
                _logger.LogInformation(
                    "Inbox обработан: messageId={MessageId}, orderId={OrderId}, outcome={Outcome}, succeeded={Succeeded}, reason={Reason}.",
                    message.MessageId, message.OrderId, outcome.Outcome, outcome.Succeeded, outcome.FailureReason);
            }
            catch (Exception ex)
            {
                var backoffSeconds = Math.Min(30, Math.Pow(2, Math.Min(message.Attempts, 5)));
                var nextRetry = DateTime.UtcNow.AddSeconds(backoffSeconds);
                await _store.RecordInboxFailureAsync(message.MessageId, ex.Message, nextRetry, ct);
                _logger.LogWarning(ex, "Ошибка обработки Inbox {MessageId}, повтор после {NextRetry:O}.",
                    message.MessageId, nextRetry);
            }
        }

        return messages.Count;
    }
}
