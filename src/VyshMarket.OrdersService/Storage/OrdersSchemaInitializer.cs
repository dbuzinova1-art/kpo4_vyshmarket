using Npgsql;

namespace VyshMarket.OrdersService;

/// <summary>
/// Создаёт таблицы orders и outbox_messages при старте Orders Service.
/// </summary>
public static class OrdersSchemaInitializer
{
    private const string SchemaSql = """
        CREATE TABLE IF NOT EXISTS orders (
            id              UUID PRIMARY KEY,
            user_id         TEXT NOT NULL,
            amount          NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
            description     TEXT NOT NULL,
            status          TEXT NOT NULL CHECK (status IN ('NEW', 'FINISHED', 'CANCELLED')),
            failure_reason  TEXT NULL,
            created_at_utc  TIMESTAMPTZ NOT NULL,
            updated_at_utc  TIMESTAMPTZ NOT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_orders_user_id_created
            ON orders (user_id, created_at_utc DESC);

        CREATE TABLE IF NOT EXISTS outbox_messages (
            id                UUID PRIMARY KEY,
            routing_key       TEXT NOT NULL,
            payload           TEXT NOT NULL,
            created_at_utc    TIMESTAMPTZ NOT NULL,
            published_at_utc  TIMESTAMPTZ NULL,
            locked_until_utc  TIMESTAMPTZ NULL,
            attempts          INT NOT NULL DEFAULT 0,
            last_error        TEXT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_orders_outbox_pending
            ON outbox_messages (created_at_utc)
            WHERE published_at_utc IS NULL;
        """;

    public static async Task EnsureCreatedAsync(string connectionString, ILogger logger, CancellationToken ct = default)
    {
        for (var attempt = 1; attempt <= 20; attempt++)
        {
            try
            {
                await using var connection = new NpgsqlConnection(connectionString);
                await connection.OpenAsync(ct);
                await using var cmd = new NpgsqlCommand(SchemaSql, connection);
                await cmd.ExecuteNonQueryAsync(ct);
                logger.LogInformation("Схема базы данных orders_db готова.");
                return;
            }
            catch (Exception ex) when (attempt < 20 && !ct.IsCancellationRequested)
            {
                logger.LogWarning(ex, "База orders_db ещё не готова (попытка {Attempt}/20), ждём...", attempt);
                await Task.Delay(TimeSpan.FromSeconds(1.5), ct);
            }
        }
    }
}
