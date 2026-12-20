using System.Text.Json.Serialization;

namespace VyshMarket.Shared;

/// <summary>
/// Задача на оплату заказа: Orders Service -> брокер -> Payments Service.
/// </summary>
public sealed record OrderPaymentRequestedMessage(
    Guid MessageId,
    Guid OrderId,
    string UserId,
    decimal Amount,
    string Description,
    DateTime CreatedAtUtc);

/// <summary>
/// Результат оплаты: Payments Service -> брокер -> Orders Service.
/// Поле Succeeded обязательно в JSON, чтобы неполное сообщение не интерпретировалось как отказ.
/// </summary>
public sealed record PaymentResultMessage(
    Guid MessageId,
    Guid OrderId,
    string UserId,
    [property: JsonRequired] bool Succeeded,
    string? FailureReason,
    DateTime ProcessedAtUtc);

/// <summary>
/// Коды причин неуспешной оплаты.
/// </summary>
public static class PaymentFailureReasons
{
    public const string AccountNotFound = "ACCOUNT_NOT_FOUND";
    public const string InsufficientFunds = "INSUFFICIENT_FUNDS";
}
