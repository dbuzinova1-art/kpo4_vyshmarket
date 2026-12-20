namespace VyshMarket.Shared;

/// <summary>
/// Ограничения денежных значений, соответствующие столбцам NUMERIC(18, 2) в PostgreSQL.
/// </summary>
public static class MoneyLimits
{
    public const decimal MaxAmount = 9_999_999_999_999_999.99m;

    public static bool IsValidAmount(decimal amount) =>
        amount > 0m
        && amount <= MaxAmount
        && decimal.Round(amount, 2) == amount;

    public static void ValidateAmount(decimal amount)
    {
        if (amount <= 0m)
            throw new ArgumentException("Сумма должна быть больше нуля.", nameof(amount));

        if (amount > MaxAmount)
            throw new ArgumentException($"Сумма превышает допустимое значение ({MaxAmount:F2}).", nameof(amount));

        if (decimal.Round(amount, 2) != amount)
            throw new ArgumentException("Сумма должна содержать не более двух знаков после запятой.", nameof(amount));
    }

    public static void ValidateTopUp(decimal balance, decimal amount)
    {
        ValidateAmount(amount);

        if (amount > MaxAmount - balance)
            throw new ArgumentException(
                $"После пополнения баланс превысит максимально допустимое значение ({MaxAmount:F2}).",
                nameof(amount));
    }
}
