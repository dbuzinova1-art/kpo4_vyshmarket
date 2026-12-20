using VyshMarket.Shared;

namespace VyshMarket.PaymentsService;

/// <summary>
/// Сущность счёта пользователя. У одного пользователя не более одного счёта (user_id — первичный ключ).
/// Поле Version используется для оптимистичной конкурентности (Compare-And-Swap).
/// </summary>
public sealed class Account
{
    public Account(string userId, decimal balance, long version, DateTime createdAtUtc, DateTime updatedAtUtc)
    {
        if (string.IsNullOrWhiteSpace(userId))
            throw new ArgumentException("user_id обязателен.", nameof(userId));
        if (balance < 0)
            throw new ArgumentException("Баланс счёта не может быть отрицательным.", nameof(balance));
        if (balance > MoneyLimits.MaxAmount)
            throw new ArgumentException($"Баланс счёта превышает допустимый предел ({MoneyLimits.MaxAmount:F2}).", nameof(balance));
        if (version < 0)
            throw new ArgumentException("Версия счёта не может быть отрицательной.", nameof(version));

        UserId = userId.Trim();
        Balance = balance;
        Version = version;
        CreatedAtUtc = createdAtUtc;
        UpdatedAtUtc = updatedAtUtc;
    }

    public string UserId { get; }
    public decimal Balance { get; }
    public long Version { get; }
    public DateTime CreatedAtUtc { get; }
    public DateTime UpdatedAtUtc { get; }

    public AccountBalanceResponse ToResponse() =>
        new(UserId, Balance, Version, CreatedAtUtc, UpdatedAtUtc);
}
