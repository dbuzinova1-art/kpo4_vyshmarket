using System.Net.Http.Json;
using System.Text;
using VyshMarket.Shared;

namespace VyshMarket.ApiGateway;

/// <summary>
/// Простой маршрутизатор запросов без бизнес-логики:
/// пересылает HTTP-запрос в целевой сервис и возвращает ответ с исходным статусом,
/// телом, заголовком Location (для 201 Created / 202 Accepted) и Retry-After (для 503).
/// При недоступности сервиса отдаёт структурированный 503 Service Unavailable.
/// </summary>
public sealed class DownstreamProxy
{
    public const string OrdersClientName = "OrdersService";
    public const string PaymentsClientName = "PaymentsService";

    private readonly IHttpClientFactory _httpClientFactory;

    public DownstreamProxy(IHttpClientFactory httpClientFactory)
    {
        _httpClientFactory = httpClientFactory;
    }

    public async Task<IResult> ForwardGetAsync(string clientName, string serviceLabel, string relativePath, CancellationToken ct)
    {
        var client = _httpClientFactory.CreateClient(clientName);
        return await SendAsync(() => client.GetAsync(relativePath, ct), serviceLabel, ct);
    }

    public async Task<IResult> ForwardPostJsonAsync<TBody>(
        string clientName,
        string serviceLabel,
        string relativePath,
        TBody body,
        CancellationToken ct)
    {
        var client = _httpClientFactory.CreateClient(clientName);
        return await SendAsync(() => client.PostAsJsonAsync(relativePath, body, ct), serviceLabel, ct);
    }

    public async Task<bool> CheckHealthAsync(string clientName, CancellationToken ct)
    {
        try
        {
            var client = _httpClientFactory.CreateClient(clientName);
            using var response = await client.GetAsync("/health", ct);
            return response.IsSuccessStatusCode;
        }
        catch
        {
            return false;
        }
    }

    private static async Task<IResult> SendAsync(
        Func<Task<HttpResponseMessage>> execute,
        string serviceLabel,
        CancellationToken ct)
    {
        try
        {
            using var response = await execute();
            var mediaType = response.Content.Headers.ContentType?.MediaType ?? "application/json";
            var content = await response.Content.ReadAsStringAsync(ct);
            var location = response.Headers.Location?.OriginalString;
            var retryAfter = response.Headers.RetryAfter?.ToString();

            return new ProxyResult((int)response.StatusCode, mediaType, content, location, retryAfter);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
        {
            var error = new ServiceErrorResponse(
                "DOWNSTREAM_UNAVAILABLE",
                serviceLabel,
                $"Сервис '{serviceLabel}' временно недоступен.",
                ex.Message,
                DateTime.UtcNow);

            return Results.Json(error, statusCode: StatusCodes.Status503ServiceUnavailable);
        }
    }

    private sealed class ProxyResult : IResult
    {
        private readonly int _statusCode;
        private readonly string _mediaType;
        private readonly string _body;
        private readonly string? _location;
        private readonly string? _retryAfter;

        public ProxyResult(int statusCode, string mediaType, string body, string? location, string? retryAfter)
        {
            _statusCode = statusCode;
            _mediaType = mediaType;
            _body = body;
            _location = location;
            _retryAfter = retryAfter;
        }

        public async Task ExecuteAsync(HttpContext httpContext)
        {
            httpContext.Response.StatusCode = _statusCode;
            httpContext.Response.ContentType = $"{_mediaType}; charset=utf-8";

            if (!string.IsNullOrWhiteSpace(_location))
                httpContext.Response.Headers.Location = _location;

            if (!string.IsNullOrWhiteSpace(_retryAfter))
                httpContext.Response.Headers.RetryAfter = _retryAfter;

            if (_body.Length > 0)
                await httpContext.Response.WriteAsync(_body, Encoding.UTF8, httpContext.RequestAborted);
        }
    }
}
