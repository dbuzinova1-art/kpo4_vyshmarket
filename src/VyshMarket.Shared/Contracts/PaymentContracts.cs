namespace VyshMarket.Shared;

/// <summary>
/// Запрос на создание счёта (у одного пользователя не более одного счёта).
/// </summary>
public sealed record CreateAccountRequest(string UserId);

/// <summary>
/// Запрос на пополнение счёта.
/// </summary>
public sealed record TopUpAccountRequest(decimal Amount);

/// <summary>
/// Текущий баланс и версия счёта (версия используется в механизме CAS).
/// </summary>
public sealed record AccountBalanceResponse(
    string UserId,
    decimal Balance,
    long Version,
    DateTime CreatedAtUtc,
    DateTime UpdatedAtUtc);

/// <summary>
/// Запись журнала операций по счёту (пополнения и списания за заказы).
/// </summary>
public sealed record AccountTransactionResponse(
    Guid Id,
    string UserId,
    Guid? OrderId,
    string Type,
    decimal Amount,
    decimal BalanceAfter,
    DateTime CreatedAtUtc);
