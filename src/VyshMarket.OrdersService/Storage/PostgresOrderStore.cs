using System.Data;
using Npgsql;
using VyshMarket.Shared;

namespace VyshMarket.OrdersService;

/// <summary>
/// PostgreSQL-адаптер хранилища заказов и таблицы Transactional Outbox.
/// </summary>
public sealed class PostgresOrderStore : IOrderStore
{
    private readonly string _connectionString;

    public PostgresOrderStore(string connectionString)
    {
        _connectionString = connectionString;
    }

    public async Task CreateOrderWithOutboxAsync(Order order, OutboxMessage outboxMessage, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);

        const string insertOrderSql = """
            INSERT INTO orders (id, user_id, amount, description, status, failure_reason, created_at_utc, updated_at_utc)
            VALUES (@id, @userId, @amount, @description, @status, @failureReason, @createdAtUtc, @updatedAtUtc);
            """;

        await using (var cmd = new NpgsqlCommand(insertOrderSql, conn, tx))
        {
            cmd.Parameters.AddWithValue("id", order.Id);
            cmd.Parameters.AddWithValue("userId", order.UserId);
            cmd.Parameters.AddWithValue("amount", order.Amount);
            cmd.Parameters.AddWithValue("description", order.Description);
            cmd.Parameters.AddWithValue("status", order.Status);
            cmd.Parameters.AddWithValue("failureReason", (object?)order.FailureReason ?? DBNull.Value);
            cmd.Parameters.AddWithValue("createdAtUtc", order.CreatedAtUtc);
            cmd.Parameters.AddWithValue("updatedAtUtc", order.UpdatedAtUtc);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        const string insertOutboxSql = """
            INSERT INTO outbox_messages (id, routing_key, payload, created_at_utc, attempts)
            VALUES (@id, @routingKey, @payload, @createdAtUtc, 0);
            """;

        await using (var cmd = new NpgsqlCommand(insertOutboxSql, conn, tx))
        {
            cmd.Parameters.AddWithValue("id", outboxMessage.Id);
            cmd.Parameters.AddWithValue("routingKey", outboxMessage.RoutingKey);
            cmd.Parameters.AddWithValue("payload", outboxMessage.Payload);
            cmd.Parameters.AddWithValue("createdAtUtc", outboxMessage.CreatedAtUtc);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
    }

    public async Task<IReadOnlyList<Order>> GetOrdersByUserAsync(string userId, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        const string sql = """
            SELECT id, user_id, amount, description, status, failure_reason, created_at_utc, updated_at_utc
            FROM orders
            WHERE user_id = @userId
            ORDER BY created_at_utc DESC;
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("userId", userId.Trim());

        var result = new List<Order>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            result.Add(ReadOrder(reader));

        return result;
    }

    public async Task<Order?> GetOrderByIdAsync(Guid orderId, string userId, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        const string sql = """
            SELECT id, user_id, amount, description, status, failure_reason, created_at_utc, updated_at_utc
            FROM orders
            WHERE id = @orderId AND user_id = @userId;
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("orderId", orderId);
        cmd.Parameters.AddWithValue("userId", userId.Trim());

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) ? ReadOrder(reader) : null;
    }

    public async Task<IReadOnlyList<OutboxMessage>> ClaimPendingOutboxAsync(
        int batchSize,
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        var now = DateTime.UtcNow;
        var leaseUntil = now.Add(leaseDuration);

        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);

        const string selectSql = """
            SELECT id, routing_key, payload, created_at_utc, attempts
            FROM outbox_messages
            WHERE published_at_utc IS NULL
              AND (locked_until_utc IS NULL OR locked_until_utc <= @now)
            ORDER BY created_at_utc ASC
            LIMIT @batchSize
            FOR UPDATE SKIP LOCKED;
            """;

        var batch = new List<OutboxMessage>();
        await using (var selectCmd = new NpgsqlCommand(selectSql, conn, tx))
        {
            selectCmd.Parameters.AddWithValue("now", now);
            selectCmd.Parameters.AddWithValue("batchSize", batchSize);

            await using var reader = await selectCmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                batch.Add(new OutboxMessage(
                    reader.GetGuid(0),
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.GetDateTime(3),
                    reader.GetInt32(4)));
            }
        }

        if (batch.Count > 0)
        {
            const string lockSql = """
                UPDATE outbox_messages
                SET locked_until_utc = @leaseUntil
                WHERE id = ANY(@ids);
                """;

            await using var lockCmd = new NpgsqlCommand(lockSql, conn, tx);
            lockCmd.Parameters.AddWithValue("leaseUntil", leaseUntil);
            lockCmd.Parameters.AddWithValue("ids", batch.Select(m => m.Id).ToArray());
            await lockCmd.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
        return batch;
    }

    public async Task MarkOutboxPublishedAsync(Guid messageId, DateTime publishedAtUtc, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        const string sql = """
            UPDATE outbox_messages
            SET published_at_utc = @publishedAtUtc,
                locked_until_utc = NULL,
                last_error = NULL
            WHERE id = @id;
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("id", messageId);
        cmd.Parameters.AddWithValue("publishedAtUtc", publishedAtUtc);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task RecordOutboxFailureAsync(
        Guid messageId,
        string error,
        DateTime nextRetryAtUtc,
        CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        const string sql = """
            UPDATE outbox_messages
            SET attempts = attempts + 1,
                last_error = @error,
                locked_until_utc = @nextRetryAtUtc
            WHERE id = @id AND published_at_utc IS NULL;
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("id", messageId);
        cmd.Parameters.AddWithValue("error", error.Length > 500 ? error[..500] : error);
        cmd.Parameters.AddWithValue("nextRetryAtUtc", nextRetryAtUtc);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<bool> ApplyPaymentResultAsync(PaymentResultMessage result, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        var targetStatus = result.Succeeded ? OrderStatus.Finished : OrderStatus.Cancelled;
        var failureReason = result.Succeeded ? null : result.FailureReason?.Trim();

        // Переход разрешён только из NEW в FINISHED/CANCELLED и строго при совпадении user_id заказа.
        const string sql = """
            UPDATE orders
            SET status = @status,
                failure_reason = @failureReason,
                updated_at_utc = @updatedAtUtc
            WHERE id = @orderId
              AND user_id = @userId
              AND status = @expectedStatus;
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("status", targetStatus);
        cmd.Parameters.AddWithValue("failureReason", (object?)failureReason ?? DBNull.Value);
        cmd.Parameters.AddWithValue("updatedAtUtc", DateTime.UtcNow);
        cmd.Parameters.AddWithValue("orderId", result.OrderId);
        cmd.Parameters.AddWithValue("userId", result.UserId.Trim());
        cmd.Parameters.AddWithValue("expectedStatus", OrderStatus.New);

        var rows = await cmd.ExecuteNonQueryAsync(ct);
        return rows > 0;
    }

    public async Task<bool> CheckHealthAsync(CancellationToken ct = default)
    {
        try
        {
            await using var conn = new NpgsqlConnection(_connectionString);
            await conn.OpenAsync(ct);
            await using var cmd = new NpgsqlCommand("SELECT 1;", conn);
            await cmd.ExecuteScalarAsync(ct);
            return true;
        }
        catch
        {
            return false;
        }
    }

    private static Order ReadOrder(NpgsqlDataReader reader) =>
        new(
            reader.GetGuid(0),
            reader.GetString(1),
            reader.GetDecimal(2),
            reader.GetString(3),
            reader.GetString(4),
            reader.IsDBNull(5) ? null : reader.GetString(5),
            reader.GetDateTime(6),
            reader.GetDateTime(7));
}
