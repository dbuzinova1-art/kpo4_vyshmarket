using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using VyshMarket.Shared;

namespace VyshMarket.PaymentsService;

/// <summary>
/// Шаг 3 (Transactional Inbox — часть 1): вычитывает задачу на оплату из RabbitMQ
/// и сохраняет её в таблицу inbox_messages (ON CONFLICT DO NOTHING), после чего отправляет BasicAck.
/// Заведомо некорректные сообщения (битый JSON, пустой userId, некорректная сумма) сразу отправляются в DLQ.
/// </summary>
public sealed class OrderPaymentConsumerWorker : BackgroundService
{
    private readonly RabbitMqOptions _options;
    private readonly IPaymentStore _store;
    private readonly ILogger<OrderPaymentConsumerWorker> _logger;

    public OrderPaymentConsumerWorker(
        RabbitMqOptions options,
        IPaymentStore store,
        ILogger<OrderPaymentConsumerWorker> logger)
    {
        _options = options;
        _store = store;
        _logger = logger;
    }

    /// <summary>
    /// Проверяет структуру и базовые инварианты входящей команды до записи в Inbox,
    /// чтобы "poison pill" не зацикливал фоновый воркер, а сразу уходил в DLQ.
    /// </summary>
    public static bool TryParseValidCommand(string json, out OrderPaymentRequestedMessage? command, out string? error)
    {
        try
        {
            command = JsonSerializer.Deserialize<OrderPaymentRequestedMessage>(json);
        }
        catch (JsonException ex)
        {
            command = null;
            error = $"Невалидный JSON: {ex.Message}";
            return false;
        }

        if (command is null)
        {
            error = "Пустое тело сообщения.";
            return false;
        }

        if (command.MessageId == Guid.Empty || command.OrderId == Guid.Empty)
        {
            command = null;
            error = "MessageId и OrderId должны быть непустыми GUID.";
            return false;
        }

        if (string.IsNullOrWhiteSpace(command.UserId))
        {
            command = null;
            error = "Поле UserId не может быть пустым.";
            return false;
        }

        if (!MoneyLimits.IsValidAmount(command.Amount))
        {
            command = null;
            error = "Сумма должна быть положительной и соответствовать формату NUMERIC(18, 2).";
            return false;
        }

        error = null;
        return true;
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
                _logger.LogWarning(ex, "Консьюмер задач оплаты потерял соединение с RabbitMQ, переподключаемся через 3 с...");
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

        using var connection = factory.CreateConnection("vyshmarket-payments-consumer");
        using var channel = connection.CreateModel();
        var channelLock = new object();

        RabbitMqTopology.Declare(channel);
        channel.BasicQos(prefetchSize: 0, prefetchCount: 10, global: false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.Received += async (_, ea) =>
        {
            var json = Encoding.UTF8.GetString(ea.Body.ToArray());

            if (!TryParseValidCommand(json, out var command, out var validationError) || command is null)
            {
                _logger.LogError(
                    "Некорректное сообщение в очереди {Queue} ({Reason}), отправляем в DLQ.",
                    QueueNames.PaymentRequestedQueue, validationError);
                lock (channelLock)
                {
                    if (channel.IsOpen)
                        channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: false);
                }
                return;
            }

            try
            {
                var inboxItem = new InboxMessage(
                    command.MessageId,
                    command.OrderId,
                    json,
                    DateTime.UtcNow,
                    Attempts: 0);

                var inserted = await _store.TryEnqueueInboxAsync(inboxItem, ct);
                _logger.LogInformation(
                    "Inbox Payments: messageId={MessageId}, orderId={OrderId}, status={Status}.",
                    command.MessageId, command.OrderId, inserted ? "saved" : "duplicate_ignored");

                // Подтверждаем брокеру ТОЛЬКО после сохранения в таблицу inbox_messages.
                lock (channelLock)
                {
                    if (channel.IsOpen)
                        channel.BasicAck(ea.DeliveryTag, multiple: false);
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Не удалось записать {MessageId} в Inbox, возвращаем сообщение в очередь.", command.MessageId);
                await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
                lock (channelLock)
                {
                    if (channel.IsOpen)
                        channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: true);
                }
            }
        };

        channel.BasicConsume(queue: QueueNames.PaymentRequestedQueue, autoAck: false, consumer: consumer);
        _logger.LogInformation("Payments Service подписан на очередь {Queue}.", QueueNames.PaymentRequestedQueue);

        while (!ct.IsCancellationRequested && connection.IsOpen && channel.IsOpen)
            await Task.Delay(TimeSpan.FromSeconds(1), ct);
    }
}
