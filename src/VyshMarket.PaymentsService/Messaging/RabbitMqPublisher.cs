using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using VyshMarket.Shared;

namespace VyshMarket.PaymentsService;

/// <summary>
/// Адаптер публикации результатов оплаты в RabbitMQ.
/// Использует mandatory: true, обработчик BasicReturn и Publisher Confirms,
/// чтобы немаршрутизируемое или неподтверждённое сообщение не помечалось отправленным.
/// </summary>
public sealed class RabbitMqPublisher : IMessagePublisher, IDisposable
{
    private readonly RabbitMqOptions _options;
    private readonly object _sync = new();
    private IConnection? _connection;
    private IModel? _channel;

    public RabbitMqPublisher(RabbitMqOptions options)
    {
        _options = options;
    }

    public void Publish(string routingKey, Guid messageId, string payloadJson)
    {
        lock (_sync)
        {
            try
            {
                var channel = EnsureChannel();
                var body = Encoding.UTF8.GetBytes(payloadJson);

                var properties = channel.CreateBasicProperties();
                properties.Persistent = true;
                properties.ContentType = "application/json";
                properties.MessageId = messageId.ToString();
                properties.Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds());

                string? returnError = null;

                void OnReturned(object? sender, BasicReturnEventArgs args)
                {
                    var error =
                        $"RabbitMQ вернул сообщение {args.BasicProperties.MessageId}: " +
                        $"{args.ReplyCode} {args.ReplyText}, routingKey={args.RoutingKey}.";
                    Interlocked.Exchange(ref returnError, error);
                }

                channel.BasicReturn += OnReturned;
                try
                {
                    channel.BasicPublish(
                        exchange: QueueNames.Exchange,
                        routingKey: routingKey,
                        mandatory: true,
                        basicProperties: properties,
                        body: body);

                    // По протоколу AMQP при mandatory: true брокер шлёт BasicReturn ДО BasicAck.
                    channel.WaitForConfirmsOrDie(TimeSpan.FromSeconds(5));

                    var error = Volatile.Read(ref returnError);
                    if (error is not null)
                        throw new InvalidOperationException(error);
                }
                finally
                {
                    channel.BasicReturn -= OnReturned;
                }
            }
            catch
            {
                ResetConnection();
                throw;
            }
        }
    }

    private IModel EnsureChannel()
    {
        if (_channel is { IsOpen: true } && _connection is { IsOpen: true })
            return _channel;

        ResetConnection();

        var factory = new ConnectionFactory
        {
            HostName = _options.Host,
            Port = _options.Port,
            UserName = _options.UserName,
            Password = _options.Password,
            AutomaticRecoveryEnabled = false
        };

        _connection = factory.CreateConnection("vyshmarket-payments-publisher");
        _channel = _connection.CreateModel();
        RabbitMqTopology.Declare(_channel);
        _channel.ConfirmSelect();
        return _channel;
    }

    private void ResetConnection()
    {
        try { _channel?.Dispose(); } catch { }
        try { _connection?.Dispose(); } catch { }
        _channel = null;
        _connection = null;
    }

    public void Dispose()
    {
        lock (_sync)
        {
            ResetConnection();
        }
    }
}
