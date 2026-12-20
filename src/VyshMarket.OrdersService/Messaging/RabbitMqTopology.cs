using RabbitMQ.Client;
using VyshMarket.Shared;

namespace VyshMarket.OrdersService;

/// <summary>
/// Объявляем durable-обменники, рабочие очереди и Dead Letter Queue (DLQ).
/// Повторный вызов идемпотентен, поэтому топологию могут безопасно объявлять оба сервиса.
/// </summary>
public static class RabbitMqTopology
{
    public static void Declare(IModel channel)
    {
        channel.ExchangeDeclare(QueueNames.Exchange, ExchangeType.Direct, durable: true, autoDelete: false);
        channel.ExchangeDeclare(QueueNames.DeadLetterExchange, ExchangeType.Direct, durable: true, autoDelete: false);

        DeclareQueueWithDlq(
            channel,
            QueueNames.PaymentRequestedQueue,
            QueueNames.PaymentRequestedRoutingKey,
            QueueNames.PaymentRequestedDlq);

        DeclareQueueWithDlq(
            channel,
            QueueNames.PaymentResultQueue,
            QueueNames.PaymentResultRoutingKey,
            QueueNames.PaymentResultDlq);
    }

    private static void DeclareQueueWithDlq(
        IModel channel,
        string queueName,
        string routingKey,
        string dlqName)
    {
        channel.QueueDeclare(dlqName, durable: true, exclusive: false, autoDelete: false, arguments: null);
        channel.QueueBind(dlqName, QueueNames.DeadLetterExchange, routingKey);

        var args = new Dictionary<string, object>
        {
            ["x-dead-letter-exchange"] = QueueNames.DeadLetterExchange,
            ["x-dead-letter-routing-key"] = routingKey
        };

        channel.QueueDeclare(queueName, durable: true, exclusive: false, autoDelete: false, arguments: args);
        channel.QueueBind(queueName, QueueNames.Exchange, routingKey);
    }
}
