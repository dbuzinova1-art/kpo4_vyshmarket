using System.Text.Json;
using VyshMarket.PaymentsService;
using VyshMarket.Shared;
using Xunit;

namespace VyshMarket.Tests;

/// <summary>
/// Тесты Payments Service:
/// - не более одного счёта у пользователя;
/// - ограничения денежных сумм и переполнение баланса NUMERIC(18, 2);
/// - отсечение poison-pill сообщений до записи в Inbox;
/// - Transactional Inbox + Outbox;
/// - effectively exactly-once при последовательных и параллельных дубликатах;
/// - три ветки оплаты: нет счёта, не хватает денег, успешное списание.
/// </summary>
public class PaymentProcessorTests
{
    private static InboxMessage BuildInboxMessage(Guid messageId, Guid orderId, string userId, decimal amount)
    {
        var payload = JsonSerializer.Serialize(new OrderPaymentRequestedMessage(
            messageId, orderId, userId, amount, "Новогодний заказ", DateTime.UtcNow));
        return new InboxMessage(messageId, orderId, payload, DateTime.UtcNow, Attempts: 0);
    }

    [Fact]
    public async Task CreateAccount_EnforcesSingleAccountPerUser()
    {
        var store = new InMemoryPaymentStore();
        var processor = new PaymentCommandProcessor(store);

        var created = await processor.CreateAccountAsync("student-1");
        Assert.Equal(0m, created.Balance);

        await Assert.ThrowsAsync<AccountAlreadyExistsException>(() =>
            processor.CreateAccountAsync("student-1"));
    }

    [Fact]
    public async Task TopUp_MissingAccount_ThrowsAccountNotFoundException()
    {
        var store = new InMemoryPaymentStore();
        var processor = new PaymentCommandProcessor(store);

        await Assert.ThrowsAsync<AccountNotFoundException>(() =>
            processor.TopUpAsync("unknown-user", 100m));

        Assert.Null(await store.GetAccountAsync("unknown-user"));
        Assert.Empty(await store.GetTransactionsAsync("unknown-user"));
    }

    [Fact]
    public async Task TopUp_ExcessiveAmount_IsRejected()
    {
        var store = new InMemoryPaymentStore();
        var processor = new PaymentCommandProcessor(store);
        await processor.CreateAccountAsync("student-limit");

        await Assert.ThrowsAsync<ArgumentException>(() =>
            processor.TopUpAsync("student-limit", 10_000_000_000_000_000m));

        var account = await store.GetAccountAsync("student-limit");
        Assert.Equal(0m, account!.Balance);
        Assert.Equal(0, account.Version);
    }

    [Fact]
    public async Task TopUp_BalanceOverflow_DoesNotChangeAccount()
    {
        var store = new InMemoryPaymentStore();
        var processor = new PaymentCommandProcessor(store);
        await processor.CreateAccountAsync("student-overflow");
        await processor.TopUpAsync("student-overflow", MoneyLimits.MaxAmount - 10m);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            processor.TopUpAsync("student-overflow", 20m));

        var account = await store.GetAccountAsync("student-overflow");
        Assert.Equal(MoneyLimits.MaxAmount - 10m, account!.Balance);
        Assert.Equal(1, account.Version);
        Assert.Single(await store.GetTransactionsAsync("student-overflow"));
    }

    [Theory]
    [InlineData("not-json")]
    [InlineData("{\"MessageId\":\"00000000-0000-0000-0000-000000000000\",\"OrderId\":\"11111111-1111-1111-1111-111111111111\",\"UserId\":\"u1\",\"Amount\":10}")]
    [InlineData("{\"MessageId\":\"11111111-1111-1111-1111-111111111111\",\"OrderId\":\"22222222-2222-2222-2222-222222222222\",\"UserId\":\"  \",\"Amount\":10}")]
    [InlineData("{\"MessageId\":\"11111111-1111-1111-1111-111111111111\",\"OrderId\":\"22222222-2222-2222-2222-222222222222\",\"UserId\":\"u1\",\"Amount\":-50}")]
    [InlineData("{\"MessageId\":\"11111111-1111-1111-1111-111111111111\",\"OrderId\":\"22222222-2222-2222-2222-222222222222\",\"UserId\":\"u1\",\"Amount\":10.999}")]
    public void ConsumerValidation_RejectsPoisonPillBeforeInbox(string rawJson)
    {
        var ok = OrderPaymentConsumerWorker.TryParseValidCommand(rawJson, out var command, out var error);

        Assert.False(ok);
        Assert.Null(command);
        Assert.False(string.IsNullOrWhiteSpace(error));
    }

    [Fact]
    public void ConsumerValidation_RejectsAmountOutsideDatabaseRange()
    {
        const string rawJson =
            "{\"MessageId\":\"11111111-1111-1111-1111-111111111111\",\"OrderId\":\"22222222-2222-2222-2222-222222222222\",\"UserId\":\"u1\",\"Amount\":10000000000000000.00}";

        var ok = OrderPaymentConsumerWorker.TryParseValidCommand(rawJson, out var command, out var error);

        Assert.False(ok);
        Assert.Null(command);
        Assert.False(string.IsNullOrWhiteSpace(error));
    }

    [Fact]
    public async Task Payment_WhenAccountMissing_EmitsFailedOutboxEvent()
    {
        var store = new InMemoryPaymentStore();
        var processor = new PaymentCommandProcessor(store);

        var orderId = Guid.NewGuid();
        var inbox = BuildInboxMessage(Guid.NewGuid(), orderId, "ghost-user", 90m);
        Assert.True(await store.TryEnqueueInboxAsync(inbox));

        var result = await processor.ProcessInboxMessageAsync(inbox);

        Assert.Equal(PaymentAttemptOutcome.Completed, result.Outcome);
        Assert.False(result.Succeeded);
        Assert.Equal(PaymentFailureReasons.AccountNotFound, result.FailureReason);

        Assert.Single(store.OutboxMessages);
        var outboxEvent = JsonSerializer.Deserialize<PaymentResultMessage>(store.OutboxMessages[0].Payload);
        Assert.NotNull(outboxEvent);
        Assert.Equal(orderId, outboxEvent!.OrderId);
        Assert.False(outboxEvent.Succeeded);
        Assert.Equal(PaymentFailureReasons.AccountNotFound, outboxEvent.FailureReason);
    }

    [Fact]
    public async Task Payment_WhenInsufficientFunds_DoesNotChangeBalanceAndEmitsFailEvent()
    {
        var store = new InMemoryPaymentStore();
        var processor = new PaymentCommandProcessor(store);

        await processor.CreateAccountAsync("student-1");
        await processor.TopUpAsync("student-1", 50m);

        var orderId = Guid.NewGuid();
        var inbox = BuildInboxMessage(Guid.NewGuid(), orderId, "student-1", 120m);
        await store.TryEnqueueInboxAsync(inbox);

        var result = await processor.ProcessInboxMessageAsync(inbox);

        Assert.Equal(PaymentAttemptOutcome.Completed, result.Outcome);
        Assert.False(result.Succeeded);
        Assert.Equal(PaymentFailureReasons.InsufficientFunds, result.FailureReason);

        var account = await store.GetAccountAsync("student-1");
        Assert.Equal(50m, account!.Balance);

        Assert.Single(store.OutboxMessages);
        var outboxEvent = JsonSerializer.Deserialize<PaymentResultMessage>(store.OutboxMessages[0].Payload);
        Assert.NotNull(outboxEvent);
        Assert.False(outboxEvent!.Succeeded);
        Assert.Equal(PaymentFailureReasons.InsufficientFunds, outboxEvent.FailureReason);
        Assert.Equal(orderId, outboxEvent.OrderId);

        var txs = await store.GetTransactionsAsync("student-1");
        Assert.DoesNotContain(txs, t => t.Type == AccountTransaction.DebitType);
    }

    [Fact]
    public async Task Payment_DuplicateMessageId_ChargesExactlyOnce()
    {
        var store = new InMemoryPaymentStore();
        var processor = new PaymentCommandProcessor(store);

        await processor.CreateAccountAsync("student-1");
        await processor.TopUpAsync("student-1", 500m);

        var messageId = Guid.NewGuid();
        var orderId = Guid.NewGuid();
        var firstDelivery = BuildInboxMessage(messageId, orderId, "student-1", 250m);
        var redelivery = BuildInboxMessage(messageId, orderId, "student-1", 250m);

        Assert.True(await store.TryEnqueueInboxAsync(firstDelivery));
        Assert.False(await store.TryEnqueueInboxAsync(redelivery));

        var firstResult = await processor.ProcessInboxMessageAsync(firstDelivery);
        var secondResult = await processor.ProcessInboxMessageAsync(redelivery);

        Assert.Equal(PaymentAttemptOutcome.Completed, firstResult.Outcome);
        Assert.True(firstResult.Succeeded);
        Assert.Equal(PaymentAttemptOutcome.AlreadyProcessed, secondResult.Outcome);

        var account = await store.GetAccountAsync("student-1");
        Assert.Equal(250m, account!.Balance);
        Assert.Single(store.OutboxMessages);
    }

    [Fact]
    public async Task Payment_DuplicateOrderIdWithDifferentMessageId_StillChargesExactlyOnce()
    {
        var store = new InMemoryPaymentStore();
        var processor = new PaymentCommandProcessor(store);

        await processor.CreateAccountAsync("student-1");
        await processor.TopUpAsync("student-1", 500m);

        var orderId = Guid.NewGuid();
        var msg1 = BuildInboxMessage(Guid.NewGuid(), orderId, "student-1", 250m);
        var msg2 = BuildInboxMessage(Guid.NewGuid(), orderId, "student-1", 250m);

        Assert.True(await store.TryEnqueueInboxAsync(msg1));
        Assert.True(await store.TryEnqueueInboxAsync(msg2));

        var r1 = await processor.ProcessInboxMessageAsync(msg1);
        var r2 = await processor.ProcessInboxMessageAsync(msg2);

        Assert.Equal(PaymentAttemptOutcome.Completed, r1.Outcome);
        Assert.True(r1.Succeeded);
        Assert.Equal(PaymentAttemptOutcome.AlreadyProcessed, r2.Outcome);

        var account = await store.GetAccountAsync("student-1");
        Assert.Equal(250m, account!.Balance);

        var txs = await store.GetTransactionsAsync("student-1");
        Assert.Single(txs, t => t.Type == AccountTransaction.DebitType);
    }

    [Fact]
    public async Task ConcurrentDuplicateOrders_ChargeExactlyOnce()
    {
        var store = new InMemoryPaymentStore(injectYieldBeforeCas: true);
        var processor = new PaymentCommandProcessor(store);

        await processor.CreateAccountAsync("student-dup");
        await processor.TopUpAsync("student-dup", 1000m);

        var sharedOrderId = Guid.NewGuid();
        var messages = new List<InboxMessage>();
        for (var i = 0; i < 20; i++)
        {
            var msg = BuildInboxMessage(Guid.NewGuid(), sharedOrderId, "student-dup", 250m);
            Assert.True(await store.TryEnqueueInboxAsync(msg));
            messages.Add(msg);
        }

        var tasks = messages
            .Select(m => Task.Run(() => processor.ProcessInboxMessageAsync(m)))
            .ToArray();

        var results = await Task.WhenAll(tasks);

        Assert.Equal(1, results.Count(r => r.Outcome == PaymentAttemptOutcome.Completed && r.Succeeded));
        Assert.Equal(19, results.Count(r => r.Outcome == PaymentAttemptOutcome.AlreadyProcessed));

        var account = await store.GetAccountAsync("student-dup");
        Assert.Equal(750m, account!.Balance);
        Assert.Equal(2, account.Version);

        var txs = await store.GetTransactionsAsync("student-dup");
        Assert.Single(txs, t => t.Type == AccountTransaction.DebitType);
        Assert.Single(store.OutboxMessages);
        Assert.Equal(1, store.PaymentOperationsCount);
    }

    [Fact]
    public async Task FailedPayment_DuplicateAfterTopUp_DoesNotCharge()
    {
        var store = new InMemoryPaymentStore();
        var processor = new PaymentCommandProcessor(store);

        await processor.CreateAccountAsync("student-retry");
        var orderId = Guid.NewGuid();

        var firstAttempt = BuildInboxMessage(Guid.NewGuid(), orderId, "student-retry", 250m);
        await store.TryEnqueueInboxAsync(firstAttempt);
        var r1 = await processor.ProcessInboxMessageAsync(firstAttempt);

        Assert.Equal(PaymentAttemptOutcome.Completed, r1.Outcome);
        Assert.False(r1.Succeeded);
        Assert.Equal(PaymentFailureReasons.InsufficientFunds, r1.FailureReason);

        // Пользователь пополняет счёт уже после того, как заказ был отклонён.
        await processor.TopUpAsync("student-retry", 500m);

        // Прилетает дубль того же заказа с новым MessageId — списания быть не должно.
        var duplicateAfterTopUp = BuildInboxMessage(Guid.NewGuid(), orderId, "student-retry", 250m);
        await store.TryEnqueueInboxAsync(duplicateAfterTopUp);
        var r2 = await processor.ProcessInboxMessageAsync(duplicateAfterTopUp);

        Assert.Equal(PaymentAttemptOutcome.AlreadyProcessed, r2.Outcome);
        Assert.False(r2.Succeeded);
        Assert.Equal(PaymentFailureReasons.InsufficientFunds, r2.FailureReason);

        var account = await store.GetAccountAsync("student-retry");
        Assert.Equal(500m, account!.Balance);

        var txs = await store.GetTransactionsAsync("student-retry");
        Assert.DoesNotContain(txs, t => t.Type == AccountTransaction.DebitType);
        Assert.Single(store.OutboxMessages);
    }
}
