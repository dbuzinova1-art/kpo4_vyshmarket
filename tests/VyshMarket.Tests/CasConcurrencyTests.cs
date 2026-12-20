using System.Text.Json;
using VyshMarket.PaymentsService;
using VyshMarket.Shared;
using Xunit;

namespace VyshMarket.Tests;

/// <summary>
/// Нагрузочные и детерминированные тесты параллельной работы над одним счётом через Compare-And-Swap (CAS).
/// Проверяют обработку CAS-конфликтов, исчерпание попыток, отсутствие потерянных обновлений и отрицательного баланса.
/// </summary>
public class CasConcurrencyTests
{
    [Fact]
    public async Task CasRetryHelper_RetriesAfterConflicts_AndSucceeds()
    {
        var attempts = 0;

        var result = await CasRetryHelper.ExecuteAsync(
            attempt: () =>
            {
                attempts++;
                var outcome = attempts < 3 ? TopUpAttemptOutcome.CasConflict : TopUpAttemptOutcome.Succeeded;
                return Task.FromResult(new TopUpAttemptResult(outcome, null));
            },
            isConflict: r => r.Outcome == TopUpAttemptOutcome.CasConflict,
            maxAttempts: 5);

        Assert.Equal(TopUpAttemptOutcome.Succeeded, result.Outcome);
        Assert.Equal(3, attempts);
    }

    [Fact]
    public async Task CasRetryHelper_ThrowsAfterRetryLimit()
    {
        var attempts = 0;

        var ex = await Assert.ThrowsAsync<CasRetryLimitExceededException>(() =>
            CasRetryHelper.ExecuteAsync(
                attempt: () =>
                {
                    attempts++;
                    return Task.FromResult(new TopUpAttemptResult(TopUpAttemptOutcome.CasConflict, null));
                },
                isConflict: r => r.Outcome == TopUpAttemptOutcome.CasConflict,
                maxAttempts: 3));

        Assert.Equal(3, attempts);
        Assert.Equal(3, ex.MaxAttempts);
    }

    [Fact]
    public async Task ParallelTopUps_NeverLoseUpdates_ViaCasRetries()
    {
        var store = new InMemoryPaymentStore(injectYieldBeforeCas: true);
        var processor = new PaymentCommandProcessor(store);
        await processor.CreateAccountAsync("student-cas");

        const int parallelCount = 30;
        const decimal topUpAmount = 10m;

        var tasks = Enumerable.Range(0, parallelCount)
            .Select(_ => Task.Run(() => processor.TopUpAsync("student-cas", topUpAmount)))
            .ToArray();

        await Task.WhenAll(tasks);

        var account = await store.GetAccountAsync("student-cas");
        Assert.NotNull(account);
        Assert.Equal(parallelCount * topUpAmount, account!.Balance);
        Assert.Equal(parallelCount, account.Version);

        var txs = await store.GetTransactionsAsync("student-cas");
        Assert.Equal(parallelCount, txs.Count);
    }

    [Fact]
    public async Task ParallelDebitsAndTopUps_PreserveExactBalanceAndNeverGoNegative()
    {
        var store = new InMemoryPaymentStore(injectYieldBeforeCas: true);
        var processor = new PaymentCommandProcessor(store);
        await processor.CreateAccountAsync("student-race");
        await processor.TopUpAsync("student-race", 500m);

        var inboxItems = new List<InboxMessage>();
        for (var i = 0; i < 10; i++)
        {
            var msgId = Guid.NewGuid();
            var orderId = Guid.NewGuid();
            var payload = JsonSerializer.Serialize(new OrderPaymentRequestedMessage(
                msgId, orderId, "student-race", 100m, $"Заказ #{i}", DateTime.UtcNow));
            var item = new InboxMessage(msgId, orderId, payload, DateTime.UtcNow, 0);
            await store.TryEnqueueInboxAsync(item);
            inboxItems.Add(item);
        }

        var debitTasks = inboxItems
            .Select(item => Task.Run(() => processor.ProcessInboxMessageAsync(item)))
            .ToList();

        var topUpTasks = Enumerable.Range(0, 3)
            .Select(_ => Task.Run(() => processor.TopUpAsync("student-race", 100m)))
            .ToList();

        await Task.WhenAll(debitTasks.Cast<Task>().Concat(topUpTasks));

        var results = debitTasks.Select(t => t.Result).ToList();
        var succeededCount = results.Count(r => r.Outcome == PaymentAttemptOutcome.Completed && r.Succeeded);
        var failedCount = results.Count(r => r.Outcome == PaymentAttemptOutcome.Completed && !r.Succeeded);

        Assert.Equal(10, succeededCount + failedCount);

        var account = await store.GetAccountAsync("student-race");
        Assert.NotNull(account);
        Assert.True(account!.Balance >= 0m, "Баланс никогда не должен становиться отрицательным.");

        // Математический инвариант: начальные 500 + 3*100 - succeededCount*100 == текущий баланс.
        var expectedBalance = 500m + 3 * 100m - succeededCount * 100m;
        Assert.Equal(expectedBalance, account.Balance);
    }
}
