namespace VyshMarket.Shared;

/// <summary>
/// Параметры подключения к брокеру RabbitMQ.
/// </summary>
public sealed class RabbitMqOptions
{
    public string Host { get; set; } = "localhost";
    public int Port { get; set; } = 5672;
    public string UserName { get; set; } = "vyshmarket";
    public string Password { get; set; } = "vyshmarket_pass";
}

/// <summary>
/// Выходной порт публикации сообщения в брокер (реализация — адаптер RabbitMQ).
/// </summary>
public interface IMessagePublisher
{
    void Publish(string routingKey, Guid messageId, string payloadJson);
}
