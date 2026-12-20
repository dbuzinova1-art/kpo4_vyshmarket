namespace VyshMarket.PaymentsService;

/// <summary>
/// Исключение исчерпания попыток оптимистичной конкурентности (CAS).
/// Позволяет вернуть клиенту временную ошибку 503 Service Unavailable вместо необработанного 500.
/// </summary>
public sealed class CasRetryLimitExceededException : InvalidOperationException
{
    public CasRetryLimitExceededException(string message, int maxAttempts)
        : base(message)
    {
        MaxAttempts = maxAttempts;
    }

    public int MaxAttempts { get; }
}

/// <summary>
/// Цикл повторов для операций Compare-And-Swap (оптимистичной конкурентности).
/// При конфликте версий делает короткую паузу со случайным джиттером, чтобы потоки не сталкивались снова.
/// </summary>
public static class CasRetryHelper
{
    public const int DefaultMaxAttempts = 25;

    public static async Task<T> ExecuteAsync<T>(
        Func<Task<T>> attempt,
        Func<T, bool> isConflict,
        int maxAttempts = DefaultMaxAttempts,
        CancellationToken ct = default)
    {
        for (var i = 1; i <= maxAttempts; i++)
        {
            var result = await attempt();
            if (!isConflict(result))
                return result;

            if (i < maxAttempts)
            {
                var maxDelayMs = Math.Min(60, 10 + i * 4);
                var delayMs = Random.Shared.Next(3, maxDelayMs);
                await Task.Delay(delayMs, ct);
            }
        }

        throw new CasRetryLimitExceededException(
            $"Не удалось изменить баланс из-за высокой конкуренции за {maxAttempts} попыток. Повторите запрос позже.",
            maxAttempts);
    }
}
