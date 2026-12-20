using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using VyshMarket.Shared;

namespace VyshMarket.OrdersService;

/// <summary>
/// Исход обработки входящего события PaymentResultMessage в Orders Service.
/// </summary>
public enum PaymentResultDisposition
{
    Applied,
    Duplicate,
    DeadLetter
}

/// <summary>
/// Шаг 6 сценария: слушает очередь результатов оплаты и идемпотентно переводит заказ
/// из NEW в FINISHED или CANCELLED. Ack отправляется только после обновления БД или подтверждения дубликата.
/// Невалидные, несогласованные или противоречивые сообщения сразу отправляются в DLQ.
/// </summary>
public sealed class PaymentResultConsumerWorker : BackgroundService
{
    private readonly RabbitMqOptions _options;
    private readonly IOrderStore _store;
    private readonly ILogger<PaymentResultConsumerWorker> _logger;

    public PaymentResultConsumerWorker(
        RabbitMqOptions options,
        IOrderStore store,
        ILogger<PaymentResultConsumerWorker> logger)
    {
        _options = options;
        _store = store;
        _logger = logger;
    }

    /// <summary>
    /// Проверяет семантическую корректность события результата оплаты.
    /// </summary>
    public static bool IsValidResult(PaymentResultMessage result)
    {
        if (result.MessageId == Guid.Empty || result.OrderId == Guid.Empty)
            return false;

        if (string.IsNullOrWhiteSpace(result.UserId))
            return false;

        if (result.ProcessedAtUtc == default)
            return false;

        if (result.Succeeded)
            return result.FailureReason is null;

        return result.FailureReason is PaymentFailureReasons.AccountNotFound
            or PaymentFailureReasons.InsufficientFunds;
    }

    /// <summary>
    /// Десериализует и проверяет событие результата оплаты до обращения в БД,
    /// чтобы неполные или противоречивые сообщения сразу уходили в DLQ.
    /// </summary>
    public static bool TryParseValidResult(string json, out PaymentResultMessage? result, out string? error)
    {
        try
        {
            result = JsonSerializer.Deserialize<PaymentResultMessage>(json);
        }
        catch (JsonException ex)
        {
            result = null;
            error = $"Невалидный JSON: {ex.Message}";
            return false;
        }

        if (result is null || !IsValidResult(result))
        {
            result = null;
            error = "Неполное или противоречивое событие PaymentResultMessage.";
            return false;
        }

        error = null;
        return true;
    }

    /// <summary>
    /// Применяет результат оплаты к заказу и различает три исхода:
    /// Applied (обновлён), Duplicate (точный повтор уже применённого результата -> ACK),
    /// DeadLetter (заказ не найден / чужой userId / противоречивый результат -> DLQ).
    /// </summary>
    public static async Task<PaymentResultDisposition> ProcessResultAsync(
        IOrderStore store,
        PaymentResultMessage result,
        ILogger logger,
        CancellationToken ct = default)
    {
        var updated = await store.ApplyPaymentResultAsync(result, ct);
        if (updated)
        {
            logger.LogInformation(
                "Результат оплаты применён к заказу {OrderId}: succeeded={Succeeded}, reason={Reason}.",
                result.OrderId, result.Succeeded, result.FailureReason);
            return PaymentResultDisposition.Applied;
        }

        var existing = await store.GetOrderByIdAsync(result.OrderId, result.UserId, ct);
        if (existing is null)
        {
            logger.LogError(
                "Заказ {OrderId} для пользователя {UserId} не найден при обработке PaymentResultMessage {MessageId}; отправляем в DLQ.",
                result.OrderId, result.UserId, result.MessageId);
            return PaymentResultDisposition.DeadLetter;
        }

        var expectedStatus = result.Succeeded ? OrderStatus.Finished : OrderStatus.Cancelled;
        var expectedReason = result.Succeeded ? null : result.FailureReason;

        if (existing.Status == expectedStatus
            && string.Equals(existing.FailureReason, expectedReason, StringComparison.Ordinal))
        {
            logger.LogInformation(
                "Дубликат результата оплаты для заказа {OrderId} (статус уже {Status}), подтверждаем сообщение.",
                result.OrderId, existing.Status);
            return PaymentResultDisposition.Duplicate;
        }

        logger.LogError(
            "Противоречивый результат оплаты для заказа {OrderId}: текущий статус {CurrentStatus} ({CurrentReason}), пришло {IncomingStatus} ({IncomingReason}); отправляем в DLQ.",
            result.OrderId, existing.Status, existing.FailureReason, expectedStatus, expectedReason);
        return PaymentResultDisposition.DeadLetter;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ConsumeLoopAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Консьюмер результатов оплаты потерял соединение с RabbitMQ, переподключаемся через 3 с...");
                await Task.Delay(TimeSpan.FromSeconds(3), stoppingToken);
            }
        }
    }

    private async Task ConsumeLoopAsync(CancellationToken ct)
    {
        var factory = new ConnectionFactory
        {
            HostName = _options.Host,
            Port = _options.Port,
            UserName = _options.UserName,
            Password = _options.Password,
            DispatchConsumersAsync = true,
            AutomaticRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(5)
        };

        using var connection = factory.CreateConnection("vyshmarket-orders-consumer");
        using var channel = connection.CreateModel();
        var channelLock = new object();

        RabbitMqTopology.Declare(channel);
        channel.BasicQos(prefetchSize: 0, prefetchCount: 10, global: false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.Received += async (_, ea) =>
        {
            var json = Encoding.UTF8.GetString(ea.Body.ToArray());

            if (!TryParseValidResult(json, out var result, out var validationError) || result is null)
            {
                _logger.LogError(
                    "Некорректное событие в очереди {Queue} ({Reason}), отправляем в DLQ.",
                    QueueNames.PaymentResultQueue, validationError);
                lock (channelLock)
                {
                    if (channel.IsOpen)
                        channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: false);
                }
                return;
            }

            try
            {
                var disposition = await ProcessResultAsync(_store, result, _logger, ct);

                lock (channelLock)
                {
                    if (!channel.IsOpen)
                        return;

                    if (disposition == PaymentResultDisposition.DeadLetter)
                        channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: false);
                    else
                        channel.BasicAck(ea.DeliveryTag, multiple: false);
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Временная ошибка при обновлении заказа {OrderId}, возвращаем сообщение в очередь.", result.OrderId);
                await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
                lock (channelLock)
                {
                    if (channel.IsOpen)
                        channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: true);
                }
            }
        };

        channel.BasicConsume(queue: QueueNames.PaymentResultQueue, autoAck: false, consumer: consumer);
        _logger.LogInformation("Orders Service подписан на очередь {Queue}.", QueueNames.PaymentResultQueue);

        while (!ct.IsCancellationRequested && connection.IsOpen && channel.IsOpen)
            await Task.Delay(TimeSpan.FromSeconds(1), ct);
    }
}
