using System.Text.Json;
using VyshMarket.PaymentsService;
using VyshMarket.Shared;

namespace VyshMarket.Tests;

/// <summary>
/// Потокобезопасный in-memory двойник IPaymentStore с реальной симуляцией CAS-конфликтов
/// (чтение версии и запись разделены, как в настоящей транзакции Read Committed в Postgres).
/// </summary>
internal sealed class InMemoryPaymentStore : IPaymentStore
{
    private readonly object _sync = new();
    private readonly Dictionary<string, Account> _accounts = new(StringComparer.Ordinal);
    private readonly List<AccountTransaction> _transactions = new();
    private readonly Dictionary<Guid, (bool Succeeded, string? Reason)> _paymentOps = new();
    private readonly Dictionary<Guid, InboxEntry> _inbox = new();
    private readonly Dictionary<Guid, OutboxEntry> _outbox = new();

    private readonly bool _injectYieldBeforeCas;
    private int _casConflictsObserved;

    public InMemoryPaymentStore(bool injectYieldBeforeCas = false)
    {
        _injectYieldBeforeCas = injectYieldBeforeCas;
    }

    public int CasConflictsObserved => Volatile.Read(ref _casConflictsObserved);

    public sealed class InboxEntry
    {
        public InboxEntry(InboxMessage message) => Message = message;
        public InboxMessage Message { get; set; }
        public bool Processed { get; set; }
        public DateTime? LockedUntilUtc { get; set; }
        public string? LastError { get; set; }
    }

    public sealed class OutboxEntry
    {
        public OutboxEntry(PaymentOutboxMessage message) => Message = message;
        public PaymentOutboxMessage Message { get; set; }
        public DateTime? PublishedAtUtc { get; set; }
        public DateTime? LockedUntilUtc { get; set; }
        public string? LastError { get; set; }
    }

    public IReadOnlyList<PaymentOutboxMessage> OutboxMessages
    {
        get { lock (_sync) { return _outbox.Values.Select(e => e.Message).ToList(); } }
    }

    public int PaymentOperationsCount
    {
        get { lock (_sync) { return _paymentOps.Count; } }
    }

    public Task<Account?> TryCreateAccountAsync(string userId, DateTime nowUtc, CancellationToken ct = default)
    {
        lock (_sync)
        {
            var id = userId.Trim();
            if (_accounts.ContainsKey(id))
                return Task.FromResult<Account?>(null);

            var acc = new Account(id, 0m, 0, nowUtc, nowUtc);
            _accounts[id] = acc;
            return Task.FromResult<Account?>(acc);
        }
    }

    public Task<Account?> GetAccountAsync(string userId, CancellationToken ct = default)
    {
        lock (_sync)
        {
            _accounts.TryGetValue(userId.Trim(), out var acc);
            return Task.FromResult<Account?>(acc);
        }
    }

    public Task<IReadOnlyList<AccountTransaction>> GetTransactionsAsync(string userId, CancellationToken ct = default)
    {
        lock (_sync)
        {
            IReadOnlyList<AccountTransaction> list = _transactions
                .Where(t => t.UserId == userId.Trim())
                .OrderByDescending(t => t.CreatedAtUtc)
                .ToList();
            return Task.FromResult(list);
        }
    }

    public async Task<TopUpAttemptResult> TryTopUpCasOnceAsync(
        string userId, decimal amount, DateTime nowUtc, CancellationToken ct = default)
    {
        var id = userId.Trim();
        Account snapshot;

        lock (_sync)
        {
            if (!_accounts.TryGetValue(id, out var existing))
                return new TopUpAttemptResult(TopUpAttemptOutcome.AccountNotFound, null);
            snapshot = existing;
        }

        // Проверяем переполнение баланса так же, как в PostgresPaymentStore.
        MoneyLimits.ValidateTopUp(snapshot.Balance, amount);

        // Даём другим потокам возможность обновить версию между чтением и CAS-записью.
        if (_injectYieldBeforeCas)
            await Task.Yield();

        lock (_sync)
        {
            if (!_accounts.TryGetValue(id, out var current))
                return new TopUpAttemptResult(TopUpAttemptOutcome.AccountNotFound, null);

            if (current.Version != snapshot.Version)
            {
                Interlocked.Increment(ref _casConflictsObserved);
                return new TopUpAttemptResult(TopUpAttemptOutcome.CasConflict, null);
            }

            MoneyLimits.ValidateTopUp(current.Balance, amount);

            var updated = new Account(id, current.Balance + amount, current.Version + 1, current.CreatedAtUtc, nowUtc);
            _accounts[id] = updated;
            _transactions.Add(new AccountTransaction(
                Guid.NewGuid(), id, null, AccountTransaction.TopUpType, amount, updated.Balance, nowUtc));
            return new TopUpAttemptResult(TopUpAttemptOutcome.Succeeded, updated);
        }
    }

    public Task<bool> TryEnqueueInboxAsync(InboxMessage message, CancellationToken ct = default)
    {
        lock (_sync)
        {
            if (_inbox.ContainsKey(message.MessageId))
                return Task.FromResult(false);

            _inbox[message.MessageId] = new InboxEntry(message);
            return Task.FromResult(true);
        }
    }

    public Task<IReadOnlyList<InboxMessage>> ClaimPendingInboxAsync(
        int batchSize, TimeSpan leaseDuration, CancellationToken ct = default)
    {
        var now = DateTime.UtcNow;
        lock (_sync)
        {
            var claimed = _inbox.Values
                .Where(e => !e.Processed && (e.LockedUntilUtc is null || e.LockedUntilUtc <= now))
                .OrderBy(e => e.Message.ReceivedAtUtc)
                .Take(batchSize)
                .ToList();

            foreach (var entry in claimed)
                entry.LockedUntilUtc = now.Add(leaseDuration);

            IReadOnlyList<InboxMessage> list = claimed.Select(e => e.Message).ToList();
            return Task.FromResult(list);
        }
    }

    public async Task<PaymentAttemptResult> TryProcessInboxPaymentCasOnceAsync(
        Guid messageId, OrderPaymentRequestedMessage command, DateTime nowUtc, CancellationToken ct = default)
    {
        var userId = command.UserId.Trim();
        Account? snapshot;

        lock (_sync)
        {
            if (!_inbox.TryGetValue(messageId, out var entry) || entry.Processed)
                return new PaymentAttemptResult(PaymentAttemptOutcome.AlreadyProcessed, false, null);

            if (_paymentOps.TryGetValue(command.OrderId, out var existingOp))
            {
                entry.Processed = true;
                entry.LockedUntilUtc = null;
                return new PaymentAttemptResult(PaymentAttemptOutcome.AlreadyProcessed, existingOp.Succeeded, existingOp.Reason);
            }

            _accounts.TryGetValue(userId, out snapshot);
        }

        if (_injectYieldBeforeCas)
            await Task.Yield();

        lock (_sync)
        {
            if (!_inbox.TryGetValue(messageId, out var entry) || entry.Processed)
                return new PaymentAttemptResult(PaymentAttemptOutcome.AlreadyProcessed, false, null);

            if (_paymentOps.TryGetValue(command.OrderId, out var existingOp))
            {
                entry.Processed = true;
                entry.LockedUntilUtc = null;
                return new PaymentAttemptResult(PaymentAttemptOutcome.AlreadyProcessed, existingOp.Succeeded, existingOp.Reason);
            }

            bool succeeded;
            string? reason;

            if (snapshot is null)
            {
                if (_accounts.ContainsKey(userId))
                {
                    Interlocked.Increment(ref _casConflictsObserved);
                    return new PaymentAttemptResult(PaymentAttemptOutcome.CasConflict, false, null);
                }
                succeeded = false;
                reason = PaymentFailureReasons.AccountNotFound;
            }
            else if (snapshot.Balance < command.Amount)
            {
                if (_accounts.TryGetValue(userId, out var latest) && latest.Version != snapshot.Version)
                {
                    Interlocked.Increment(ref _casConflictsObserved);
                    return new PaymentAttemptResult(PaymentAttemptOutcome.CasConflict, false, null);
                }
                succeeded = false;
                reason = PaymentFailureReasons.InsufficientFunds;
            }
            else
            {
                var current = _accounts[userId];
                if (current.Version != snapshot.Version || current.Balance < command.Amount)
                {
                    Interlocked.Increment(ref _casConflictsObserved);
                    return new PaymentAttemptResult(PaymentAttemptOutcome.CasConflict, false, null);
                }

                var updated = new Account(
                    userId, current.Balance - command.Amount, current.Version + 1, current.CreatedAtUtc, nowUtc);
                _accounts[userId] = updated;
                _transactions.Add(new AccountTransaction(
                    Guid.NewGuid(), userId, command.OrderId, AccountTransaction.DebitType, command.Amount, updated.Balance, nowUtc));

                succeeded = true;
                reason = null;
            }

            _paymentOps[command.OrderId] = (succeeded, reason);

            var outboxId = Guid.NewGuid();
            var resultEvent = new PaymentResultMessage(outboxId, command.OrderId, userId, succeeded, reason, nowUtc);
            _outbox[outboxId] = new OutboxEntry(new PaymentOutboxMessage(
                outboxId, QueueNames.PaymentResultRoutingKey, JsonSerializer.Serialize(resultEvent), nowUtc, 0));

            entry.Processed = true;
            entry.LockedUntilUtc = null;

            return new PaymentAttemptResult(PaymentAttemptOutcome.Completed, succeeded, reason);
        }
    }

    public Task RecordInboxFailureAsync(Guid messageId, string error, DateTime nextRetryAtUtc, CancellationToken ct = default)
    {
        lock (_sync)
        {
            if (_inbox.TryGetValue(messageId, out var entry) && !entry.Processed)
            {
                entry.Message = entry.Message with { Attempts = entry.Message.Attempts + 1 };
                entry.LastError = error;
                entry.LockedUntilUtc = nextRetryAtUtc;
            }
        }
        return Task.CompletedTask;
    }

    public Task<IReadOnlyList<PaymentOutboxMessage>> ClaimPendingOutboxAsync(
        int batchSize, TimeSpan leaseDuration, CancellationToken ct = default)
    {
        var now = DateTime.UtcNow;
        lock (_sync)
        {
            var claimed = _outbox.Values
                .Where(e => e.PublishedAtUtc is null && (e.LockedUntilUtc is null || e.LockedUntilUtc <= now))
                .OrderBy(e => e.Message.CreatedAtUtc)
                .Take(batchSize)
                .ToList();

            foreach (var entry in claimed)
                entry.LockedUntilUtc = now.Add(leaseDuration);

            IReadOnlyList<PaymentOutboxMessage> result = claimed.Select(e => e.Message).ToList();
            return Task.FromResult(result);
        }
    }

    public Task MarkOutboxPublishedAsync(Guid messageId, DateTime publishedAtUtc, CancellationToken ct = default)
    {
        lock (_sync)
        {
            if (_outbox.TryGetValue(messageId, out var entry))
            {
                entry.PublishedAtUtc = publishedAtUtc;
                entry.LockedUntilUtc = null;
            }
        }
        return Task.CompletedTask;
    }

    public Task RecordOutboxFailureAsync(Guid messageId, string error, DateTime nextRetryAtUtc, CancellationToken ct = default)
    {
        lock (_sync)
        {
            if (_outbox.TryGetValue(messageId, out var entry) && entry.PublishedAtUtc is null)
            {
                entry.Message = entry.Message with { Attempts = entry.Message.Attempts + 1 };
                entry.LastError = error;
                entry.LockedUntilUtc = nextRetryAtUtc;
            }
        }
        return Task.CompletedTask;
    }

    public Task<bool> CheckHealthAsync(CancellationToken ct = default) => Task.FromResult(true);
}
