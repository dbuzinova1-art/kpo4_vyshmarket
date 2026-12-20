using System.Text.Json;
using VyshMarket.Shared;

namespace VyshMarket.PaymentsService;

public sealed class AccountAlreadyExistsException : Exception
{
    public AccountAlreadyExistsException(string userId)
        : base($"Счёт для пользователя '{userId}' уже существует.")
    {
    }
}

public sealed class AccountNotFoundException : Exception
{
    public AccountNotFoundException(string userId)
        : base($"Счёт для пользователя '{userId}' не найден.")
    {
    }
}

/// <summary>
/// Координирует бизнес-операции Payments Service: создание счёта, CAS-пополнение и CAS-списание из Inbox.
/// Вынесен из Program.cs, чтобы все сценарии можно было напрямую тестировать в xUnit.
/// </summary>
public sealed class PaymentCommandProcessor
{
    private readonly IPaymentStore _store;

    public PaymentCommandProcessor(IPaymentStore store)
    {
        _store = store;
    }

    public async Task<Account> CreateAccountAsync(string userId, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(userId))
            throw new ArgumentException("user_id обязателен.", nameof(userId));

        var created = await _store.TryCreateAccountAsync(userId.Trim(), DateTime.UtcNow, ct);
        if (created is null)
            throw new AccountAlreadyExistsException(userId.Trim());

        return created;
    }

    public async Task<Account> TopUpAsync(string userId, decimal amount, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(userId))
            throw new ArgumentException("user_id обязателен.", nameof(userId));

        MoneyLimits.ValidateAmount(amount);

        var normalizedUserId = userId.Trim();

        var result = await CasRetryHelper.ExecuteAsync(
            attempt: () => _store.TryTopUpCasOnceAsync(normalizedUserId, amount, DateTime.UtcNow, ct),
            isConflict: r => r.Outcome == TopUpAttemptOutcome.CasConflict,
            ct: ct);

        if (result.Outcome == TopUpAttemptOutcome.AccountNotFound || result.Account is null)
            throw new AccountNotFoundException(normalizedUserId);

        return result.Account;
    }

    public async Task<PaymentAttemptResult> ProcessInboxMessageAsync(InboxMessage inboxMessage, CancellationToken ct = default)
    {
        var command = JsonSerializer.Deserialize<OrderPaymentRequestedMessage>(inboxMessage.Payload)
            ?? throw new InvalidOperationException($"Не удалось разобрать payload Inbox-сообщения {inboxMessage.MessageId}.");

        if (string.IsNullOrWhiteSpace(command.UserId))
            throw new InvalidOperationException($"Пустой UserId в заказе {command.OrderId}.");

        if (!MoneyLimits.IsValidAmount(command.Amount))
            throw new InvalidOperationException($"Некорректная сумма списания {command.Amount} в заказе {command.OrderId}.");

        return await CasRetryHelper.ExecuteAsync(
            attempt: () => _store.TryProcessInboxPaymentCasOnceAsync(
                inboxMessage.MessageId, command, DateTime.UtcNow, ct),
            isConflict: r => r.Outcome == PaymentAttemptOutcome.CasConflict,
            ct: ct);
    }
}
