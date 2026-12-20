namespace VyshMarket.Shared;

/// <summary>
/// Имена обменников, очередей и ключей маршрутизации RabbitMQ.
/// </summary>
public static class QueueNames
{
    public const string Exchange = "vyshmarket.events";
    public const string DeadLetterExchange = "vyshmarket.dlx";

    public const string PaymentRequestedQueue = "orders.payment-requested";
    public const string PaymentRequestedRoutingKey = "orders.payment-requested";
    public const string PaymentRequestedDlq = "orders.payment-requested.dlq";

    public const string PaymentResultQueue = "payments.result";
    public const string PaymentResultRoutingKey = "payments.result";
    public const string PaymentResultDlq = "payments.result.dlq";
}
