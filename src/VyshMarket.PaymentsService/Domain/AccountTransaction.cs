using VyshMarket.Shared;

namespace VyshMarket.PaymentsService;

/// <summary>
/// Запись журнала движения средств по счёту (пополнение или списание за заказ).
/// </summary>
public sealed record AccountTransaction(
    Guid Id,
    string UserId,
    Guid? OrderId,
    string Type,
    decimal Amount,
    decimal BalanceAfter,
    DateTime CreatedAtUtc)
{
    public const string TopUpType = "TOP_UP";
    public const string DebitType = "DEBIT";

    public AccountTransactionResponse ToResponse() =>
        new(Id, UserId, OrderId, Type, Amount, BalanceAfter, CreatedAtUtc);
}
