using VyshMarket.Shared;

namespace VyshMarket.PaymentsService;

public enum TopUpAttemptOutcome
{
    Succeeded,
    AccountNotFound,
    CasConflict
}

public sealed record TopUpAttemptResult(TopUpAttemptOutcome Outcome, Account? Account);

public enum PaymentAttemptOutcome
{
    Completed,
    AlreadyProcessed,
    CasConflict
}

public sealed record PaymentAttemptResult(PaymentAttemptOutcome Outcome, bool Succeeded, string? FailureReason);

/// <summary>
/// Порт хранилища Payments Service: счета, журнал операций, Transactional Inbox и Transactional Outbox.
/// </summary>
public interface IPaymentStore
{
    /// <summary>
    /// Создаёт счёт пользователя. Возвращает null, если счёт уже существует (инвариант «не более одного счёта»).
    /// </summary>
    Task<Account?> TryCreateAccountAsync(string userId, DateTime nowUtc, CancellationToken ct = default);

    Task<Account?> GetAccountAsync(string userId, CancellationToken ct = default);

    Task<IReadOnlyList<AccountTransaction>> GetTransactionsAsync(string userId, CancellationToken ct = default);

    /// <summary>
    /// Одна попытка пополнения счёта через Compare-And-Swap по Version.
    /// При параллельном изменении возвращает CasConflict для повтора.
    /// </summary>
    Task<TopUpAttemptResult> TryTopUpCasOnceAsync(string userId, decimal amount, DateTime nowUtc, CancellationToken ct = default);

    /// <summary>
    /// Transactional Inbox (часть 1): сохраняет входящее сообщение с дедупликацией по MessageId.
    /// Возвращает true, если сообщение новое, и false, если это дубликат.
    /// </summary>
    Task<bool> TryEnqueueInboxAsync(InboxMessage message, CancellationToken ct = default);

    Task<IReadOnlyList<InboxMessage>> ClaimPendingInboxAsync(int batchSize, TimeSpan leaseDuration, CancellationToken ct = default);

    /// <summary>
    /// Transactional Inbox (часть 2) + CAS-списание + Transactional Outbox (часть 1) в одной транзакции.
    /// </summary>
    Task<PaymentAttemptResult> TryProcessInboxPaymentCasOnceAsync(
        Guid messageId,
        OrderPaymentRequestedMessage command,
        DateTime nowUtc,
        CancellationToken ct = default);

    Task RecordInboxFailureAsync(Guid messageId, string error, DateTime nextRetryAtUtc, CancellationToken ct = default);

    Task<IReadOnlyList<PaymentOutboxMessage>> ClaimPendingOutboxAsync(int batchSize, TimeSpan leaseDuration, CancellationToken ct = default);

    Task MarkOutboxPublishedAsync(Guid messageId, DateTime publishedAtUtc, CancellationToken ct = default);

    Task RecordOutboxFailureAsync(Guid messageId, string error, DateTime nextRetryAtUtc, CancellationToken ct = default);

    Task<bool> CheckHealthAsync(CancellationToken ct = default);
}
