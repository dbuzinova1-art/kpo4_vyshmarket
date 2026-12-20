using VyshMarket.Shared;

namespace VyshMarket.OrdersService;

/// <summary>
/// Сущность заказа. Инварианты проверяются при создании,
/// а переход статуса разрешён только из NEW в конечное состояние (FINISHED / CANCELLED).
/// </summary>
public sealed class Order
{
    public Order(
        Guid id,
        string userId,
        decimal amount,
        string description,
        string status,
        string? failureReason,
        DateTime createdAtUtc,
        DateTime updatedAtUtc)
    {
        if (id == Guid.Empty)
            throw new ArgumentException("ID заказа не может быть пустым.", nameof(id));
        if (string.IsNullOrWhiteSpace(userId))
            throw new ArgumentException("user_id обязателен.", nameof(userId));

        MoneyLimits.ValidateAmount(amount);

        if (string.IsNullOrWhiteSpace(description))
            throw new ArgumentException("Описание заказа не может быть пустым.", nameof(description));

        Id = id;
        UserId = userId.Trim();
        Amount = amount;
        Description = description.Trim();
        Status = status;
        FailureReason = failureReason;
        CreatedAtUtc = createdAtUtc;
        UpdatedAtUtc = updatedAtUtc;
    }

    public Guid Id { get; }
    public string UserId { get; }
    public decimal Amount { get; }
    public string Description { get; }
    public string Status { get; }
    public string? FailureReason { get; }
    public DateTime CreatedAtUtc { get; }
    public DateTime UpdatedAtUtc { get; }

    public static Order CreateNew(string userId, decimal amount, string description, DateTime nowUtc) =>
        new(Guid.NewGuid(), userId, amount, description, OrderStatus.New, null, nowUtc, nowUtc);

    public OrderResponse ToResponse() =>
        new(Id, UserId, Amount, Description, Status, FailureReason, CreatedAtUtc, UpdatedAtUtc);
}
