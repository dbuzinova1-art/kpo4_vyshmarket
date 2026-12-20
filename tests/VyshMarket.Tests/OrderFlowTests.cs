using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using VyshMarket.OrdersService;
using VyshMarket.Shared;
using Xunit;

namespace VyshMarket.Tests;

/// <summary>
/// Тесты Orders Service: валидация сумм и полей, атомарная запись Order + Outbox,
/// публикация с ретраем при сбое брокера, валидация событий результата, различение дублей/противоречий
/// и идемпотентное обновление статуса заказа.
/// </summary>
public class OrderFlowTests
{
    private sealed class RecordingPublisher : IMessagePublisher
    {
        public bool ShouldFail { get; set; }
        public List<(string RoutingKey, Guid MessageId, string Payload)> Published { get; } = new();

        public void Publish(string routingKey, Guid messageId, string payloadJson)
        {
            if (ShouldFail)
                throw new InvalidOperationException("Брокер временно недоступен.");
            Published.Add((routingKey, messageId, payloadJson));
        }
    }

    [Fact]
    public async Task CreateOrder_SavesNewOrderAndOutboxMessageAtomically()
    {
        var store = new InMemoryOrderStore();
        var service = new OrderCommandService(store);

        var order = await service.CreateOrderAsync(
            new CreateOrderRequest("student-1", 250m, "Термос Горячий фикс"));

        Assert.Equal(OrderStatus.New, order.Status);
        Assert.Equal(250m, order.Amount);
        Assert.Single(store.OutboxSnapshot);

        var outbox = store.OutboxSnapshot[0];
        Assert.Equal(QueueNames.PaymentRequestedRoutingKey, outbox.Message.RoutingKey);
        Assert.Null(outbox.PublishedAtUtc);

        var payload = JsonSerializer.Deserialize<OrderPaymentRequestedMessage>(outbox.Message.Payload);
        Assert.NotNull(payload);
        Assert.Equal(order.Id, payload!.OrderId);
        Assert.Equal("student-1", payload.UserId);
        Assert.Equal(250m, payload.Amount);
    }

    [Theory]
    [InlineData("", 100, "Кружка")]
    [InlineData("student-1", 0, "Кружка")]
    [InlineData("student-1", -50, "Кружка")]
    [InlineData("student-1", 10.123, "Кружка")]
    [InlineData("student-1", 100, "   ")]
    public async Task CreateOrder_RejectsInvalidInput(string userId, decimal amount, string description)
    {
        var store = new InMemoryOrderStore();
        var service = new OrderCommandService(store);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            service.CreateOrderAsync(new CreateOrderRequest(userId, amount, description)));

        Assert.Empty(store.OutboxSnapshot);
    }

    [Fact]
    public async Task CreateOrder_ExcessiveAmount_IsRejected()
    {
        var store = new InMemoryOrderStore();
        var service = new OrderCommandService(store);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            service.CreateOrderAsync(new CreateOrderRequest("student-1", MoneyLimits.MaxAmount + 0.01m, "Сверхлимитный заказ")));

        Assert.Empty(store.OutboxSnapshot);
    }

    [Fact]
    public async Task OutboxWorker_PublishesPendingMessage_AndMarksPublished()
    {
        var store = new InMemoryOrderStore();
        var service = new OrderCommandService(store);
        var publisher = new RecordingPublisher();
        var worker = new OrderOutboxPublisherWorker(store, publisher, NullLogger<OrderOutboxPublisherWorker>.Instance);

        await service.CreateOrderAsync(new CreateOrderRequest("student-1", 120m, "Кружка Я сдал КПО"));

        var count = await worker.PublishBatchOnceAsync();

        Assert.Equal(1, count);
        Assert.Single(publisher.Published);
        Assert.NotNull(store.OutboxSnapshot[0].PublishedAtUtc);

        // Повторный проход больше не отправляет уже опубликованную запись.
        var secondCount = await worker.PublishBatchOnceAsync();
        Assert.Equal(0, secondCount);
        Assert.Single(publisher.Published);
    }

    [Fact]
    public async Task OutboxWorker_WhenBrokerFails_KeepsMessageUnpublishedAndIncrementsAttempts()
    {
        var store = new InMemoryOrderStore();
        var service = new OrderCommandService(store);
        var publisher = new RecordingPublisher { ShouldFail = true };
        var worker = new OrderOutboxPublisherWorker(store, publisher, NullLogger<OrderOutboxPublisherWorker>.Instance);

        await service.CreateOrderAsync(new CreateOrderRequest("student-1", 90m, "Книга Inbox для чайников"));

        await worker.PublishBatchOnceAsync();

        Assert.Empty(publisher.Published);
        Assert.Null(store.OutboxSnapshot[0].PublishedAtUtc);
        Assert.Equal(1, store.OutboxSnapshot[0].Message.Attempts);
        Assert.NotNull(store.OutboxSnapshot[0].LastError);
    }

    [Fact]
    public void PaymentResult_WithoutSucceeded_IsRejected()
    {
        const string jsonWithoutSucceeded =
            "{\"MessageId\":\"11111111-1111-1111-1111-111111111111\",\"OrderId\":\"22222222-2222-2222-2222-222222222222\",\"UserId\":\"student-1\",\"FailureReason\":null,\"ProcessedAtUtc\":\"2026-12-20T10:00:00Z\"}";

        Assert.Throws<JsonException>(() => JsonSerializer.Deserialize<PaymentResultMessage>(jsonWithoutSucceeded));

        var ok = PaymentResultConsumerWorker.TryParseValidResult(jsonWithoutSucceeded, out var parsed, out var error);
        Assert.False(ok);
        Assert.Null(parsed);
        Assert.False(string.IsNullOrWhiteSpace(error));
    }

    [Theory]
    [InlineData("not-json")]
    [InlineData("{\"MessageId\":\"00000000-0000-0000-0000-000000000000\",\"OrderId\":\"11111111-1111-1111-1111-111111111111\",\"UserId\":\"u1\",\"Succeeded\":true,\"FailureReason\":null,\"ProcessedAtUtc\":\"2026-12-20T10:00:00Z\"}")]
    [InlineData("{\"MessageId\":\"11111111-1111-1111-1111-111111111111\",\"OrderId\":\"00000000-0000-0000-0000-000000000000\",\"UserId\":\"u1\",\"Succeeded\":true,\"FailureReason\":null,\"ProcessedAtUtc\":\"2026-12-20T10:00:00Z\"}")]
    [InlineData("{\"MessageId\":\"11111111-1111-1111-1111-111111111111\",\"OrderId\":\"22222222-2222-2222-2222-222222222222\",\"UserId\":\"  \",\"Succeeded\":true,\"FailureReason\":null,\"ProcessedAtUtc\":\"2026-12-20T10:00:00Z\"}")]
    [InlineData("{\"MessageId\":\"11111111-1111-1111-1111-111111111111\",\"OrderId\":\"22222222-2222-2222-2222-222222222222\",\"UserId\":\"u1\",\"Succeeded\":false,\"FailureReason\":null,\"ProcessedAtUtc\":\"2026-12-20T10:00:00Z\"}")]
    [InlineData("{\"MessageId\":\"11111111-1111-1111-1111-111111111111\",\"OrderId\":\"22222222-2222-2222-2222-222222222222\",\"UserId\":\"u1\",\"Succeeded\":true,\"FailureReason\":\"INSUFFICIENT_FUNDS\",\"ProcessedAtUtc\":\"2026-12-20T10:00:00Z\"}")]
    [InlineData("{\"MessageId\":\"11111111-1111-1111-1111-111111111111\",\"OrderId\":\"22222222-2222-2222-2222-222222222222\",\"UserId\":\"u1\",\"Succeeded\":false,\"FailureReason\":\"UNKNOWN_CODE\",\"ProcessedAtUtc\":\"2026-12-20T10:00:00Z\"}")]
    public void PaymentResult_WithInconsistentReason_IsRejected(string rawJson)
    {
        var ok = PaymentResultConsumerWorker.TryParseValidResult(rawJson, out var result, out var error);

        Assert.False(ok);
        Assert.Null(result);
        Assert.False(string.IsNullOrWhiteSpace(error));
    }

    [Fact]
    public async Task ApplyPaymentResult_WithWrongUser_DoesNotChangeOrder()
    {
        var store = new InMemoryOrderStore();
        var service = new OrderCommandService(store);
        var order = await service.CreateOrderAsync(new CreateOrderRequest("student-1", 250m, "Термос"));

        var wrongUserEvent = new PaymentResultMessage(
            Guid.NewGuid(), order.Id, "another-user", Succeeded: true, FailureReason: null, DateTime.UtcNow);

        var disposition = await PaymentResultConsumerWorker.ProcessResultAsync(
            store, wrongUserEvent, NullLogger.Instance);

        Assert.Equal(PaymentResultDisposition.DeadLetter, disposition);

        var stillNew = await store.GetOrderByIdAsync(order.Id, "student-1");
        Assert.Equal(OrderStatus.New, stillNew!.Status);
    }

    [Fact]
    public async Task CancelledOrder_CannotBecomeFinishedOnLateResult()
    {
        var store = new InMemoryOrderStore();
        var service = new OrderCommandService(store);
        var order = await service.CreateOrderAsync(new CreateOrderRequest("student-1", 250m, "Термос"));

        var cancelEvent = new PaymentResultMessage(
            Guid.NewGuid(), order.Id, "student-1", Succeeded: false, PaymentFailureReasons.InsufficientFunds, DateTime.UtcNow);

        var first = await PaymentResultConsumerWorker.ProcessResultAsync(store, cancelEvent, NullLogger.Instance);
        Assert.Equal(PaymentResultDisposition.Applied, first);

        // Повтор того же отказа — дубликат (ACK).
        var duplicate = await PaymentResultConsumerWorker.ProcessResultAsync(store, cancelEvent, NullLogger.Instance);
        Assert.Equal(PaymentResultDisposition.Duplicate, duplicate);

        // Противоречащее событие успеха отправляется в DLQ и не меняет статус CANCELLED.
        var lateSuccess = new PaymentResultMessage(
            Guid.NewGuid(), order.Id, "student-1", Succeeded: true, FailureReason: null, DateTime.UtcNow);
        var contradicting = await PaymentResultConsumerWorker.ProcessResultAsync(store, lateSuccess, NullLogger.Instance);
        Assert.Equal(PaymentResultDisposition.DeadLetter, contradicting);

        var finalOrder = await store.GetOrderByIdAsync(order.Id, "student-1");
        Assert.Equal(OrderStatus.Cancelled, finalOrder!.Status);
        Assert.Equal(PaymentFailureReasons.InsufficientFunds, finalOrder.FailureReason);
    }

    [Fact]
    public async Task ApplyPaymentResult_IsIdempotent_AndNeverOverwritesFinalStatus()
    {
        var store = new InMemoryOrderStore();
        var service = new OrderCommandService(store);
        var order = await service.CreateOrderAsync(new CreateOrderRequest("student-1", 250m, "Термос"));

        var successEvent = new PaymentResultMessage(
            Guid.NewGuid(), order.Id, "student-1", Succeeded: true, FailureReason: null, DateTime.UtcNow);

        // Первое событие переводит NEW -> FINISHED.
        Assert.Equal(
            PaymentResultDisposition.Applied,
            await PaymentResultConsumerWorker.ProcessResultAsync(store, successEvent, NullLogger.Instance));

        // Дубликат того же события подтверждается без изменений.
        Assert.Equal(
            PaymentResultDisposition.Duplicate,
            await PaymentResultConsumerWorker.ProcessResultAsync(store, successEvent, NullLogger.Instance));

        // Противоречащее событие с CANCELLED уходит в DLQ и не перезаписывает FINISHED.
        var lateCancel = new PaymentResultMessage(
            Guid.NewGuid(), order.Id, "student-1", Succeeded: false, PaymentFailureReasons.InsufficientFunds, DateTime.UtcNow);
        Assert.Equal(
            PaymentResultDisposition.DeadLetter,
            await PaymentResultConsumerWorker.ProcessResultAsync(store, lateCancel, NullLogger.Instance));

        var finalOrder = await store.GetOrderByIdAsync(order.Id, "student-1");
        Assert.Equal(OrderStatus.Finished, finalOrder!.Status);
        Assert.Null(finalOrder.FailureReason);
    }
}
