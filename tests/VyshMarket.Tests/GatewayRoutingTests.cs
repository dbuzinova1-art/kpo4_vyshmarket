using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using VyshMarket.ApiGateway;
using VyshMarket.Shared;
using Xunit;

namespace VyshMarket.Tests;

/// <summary>
/// Тесты API Gateway: прозрачная проброска статуса, тела ответа, заголовков Location / Retry-After
/// и корректный 503 при падении downstream-сервиса.
/// </summary>
public class GatewayRoutingTests
{
    private sealed class StubHttpMessageHandler : HttpMessageHandler
    {
        private readonly Func<HttpRequestMessage, HttpResponseMessage> _handler;

        public StubHttpMessageHandler(Func<HttpRequestMessage, HttpResponseMessage> handler) =>
            _handler = handler;

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(_handler(request));
    }

    private sealed class SingleClientFactory : IHttpClientFactory
    {
        private readonly HttpClient _client;
        public SingleClientFactory(HttpClient client) => _client = client;
        public HttpClient CreateClient(string name) => _client;
    }

    [Fact]
    public async Task ForwardGet_PreservesDownstreamStatusAndJsonBody()
    {
        var handler = new StubHttpMessageHandler(_ => new HttpResponseMessage(HttpStatusCode.OK)
        {
            Content = new StringContent("{\"userId\":\"student-1\",\"balance\":300.0}", Encoding.UTF8, "application/json")
        });

        var client = new HttpClient(handler) { BaseAddress = new Uri("http://payments-service:8082") };
        var proxy = new DownstreamProxy(new SingleClientFactory(client));

        var result = await proxy.ForwardGetAsync(
            DownstreamProxy.PaymentsClientName,
            "payments-service",
            "/api/payments/accounts/student-1/balance",
            CancellationToken.None);

        var (statusCode, body, _, _) = await ExecuteResultAsync(result);
        Assert.Equal(StatusCodes.Status200OK, statusCode);
        Assert.Contains("300.0", body);
    }

    [Fact]
    public async Task ForwardPost_PreservesAcceptedStatusAndLocationHeader()
    {
        var orderId = Guid.NewGuid();
        var expectedLocation = $"/api/orders/{orderId}?userId=student-1";
        var handler = new StubHttpMessageHandler(_ =>
        {
            var resp = new HttpResponseMessage(HttpStatusCode.Accepted)
            {
                Content = new StringContent("{\"status\":\"NEW\"}", Encoding.UTF8, "application/json")
            };
            resp.Headers.Location = new Uri(expectedLocation, UriKind.Relative);
            return resp;
        });

        var client = new HttpClient(handler) { BaseAddress = new Uri("http://orders-service:8081") };
        var proxy = new DownstreamProxy(new SingleClientFactory(client));

        var result = await proxy.ForwardPostJsonAsync(
            DownstreamProxy.OrdersClientName,
            "orders-service",
            "/api/orders",
            new CreateOrderRequest("student-1", 250m, "Термос"),
            CancellationToken.None);

        var (statusCode, body, location, _) = await ExecuteResultAsync(result);
        Assert.Equal(StatusCodes.Status202Accepted, statusCode);
        Assert.Equal(expectedLocation, location);
        Assert.Contains("NEW", body);
    }

    [Fact]
    public async Task ForwardPost_PreservesRetryAfterHeaderOnServiceUnavailable()
    {
        var handler = new StubHttpMessageHandler(_ =>
        {
            var resp = new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
            {
                Content = new StringContent("{\"errorCode\":\"ACCOUNT_BUSY\"}", Encoding.UTF8, "application/json")
            };
            resp.Headers.RetryAfter = new RetryConditionHeaderValue(TimeSpan.FromSeconds(1));
            return resp;
        });

        var client = new HttpClient(handler) { BaseAddress = new Uri("http://payments-service:8082") };
        var proxy = new DownstreamProxy(new SingleClientFactory(client));

        var result = await proxy.ForwardPostJsonAsync(
            DownstreamProxy.PaymentsClientName,
            "payments-service",
            "/api/payments/accounts/student-1/top-up",
            new TopUpAccountRequest(100m),
            CancellationToken.None);

        var (statusCode, body, _, retryAfter) = await ExecuteResultAsync(result);
        Assert.Equal(StatusCodes.Status503ServiceUnavailable, statusCode);
        Assert.Equal("1", retryAfter);
        Assert.Contains("ACCOUNT_BUSY", body);
    }

    [Fact]
    public async Task ForwardPost_WhenDownstreamUnavailable_ReturnsStructured503()
    {
        var handler = new StubHttpMessageHandler(_ => throw new HttpRequestException("Connection refused"));
        var client = new HttpClient(handler) { BaseAddress = new Uri("http://payments-service:8082") };
        var proxy = new DownstreamProxy(new SingleClientFactory(client));

        var result = await proxy.ForwardPostJsonAsync(
            DownstreamProxy.PaymentsClientName,
            "payments-service",
            "/api/payments/accounts",
            new CreateAccountRequest("student-1"),
            CancellationToken.None);

        var (statusCode, body, _, _) = await ExecuteResultAsync(result);
        Assert.Equal(StatusCodes.Status503ServiceUnavailable, statusCode);

        var error = JsonSerializer.Deserialize<ServiceErrorResponse>(
            body, new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
        Assert.NotNull(error);
        Assert.Equal("DOWNSTREAM_UNAVAILABLE", error!.ErrorCode);
        Assert.Equal("payments-service", error.Service);
    }

    private static async Task<(int StatusCode, string Body, string? Location, string? RetryAfter)> ExecuteResultAsync(IResult result)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var context = new DefaultHttpContext
        {
            RequestServices = services.BuildServiceProvider()
        };
        context.Response.Body = new MemoryStream();

        await result.ExecuteAsync(context);
        context.Response.Body.Position = 0;

        using var reader = new StreamReader(context.Response.Body, Encoding.UTF8);
        var body = await reader.ReadToEndAsync();
        var location = context.Response.Headers.Location.FirstOrDefault();
        var retryAfter = context.Response.Headers.RetryAfter.FirstOrDefault();
        return (context.Response.StatusCode, body, location, retryAfter);
    }
}
