namespace VyshMarket.Shared;

/// <summary>
/// Единый формат ответа об ошибке для микросервисов и API Gateway.
/// </summary>
public sealed record ServiceErrorResponse(
    string ErrorCode,
    string Service,
    string Message,
    string? Details,
    DateTime TimestampUtc);
