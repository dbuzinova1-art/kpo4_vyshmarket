using Npgsql;

namespace VyshMarket.PaymentsService;

/// <summary>
/// Создаёт таблицы счетов, журнала операций, Inbox и Outbox при старте Payments Service.
/// </summary>
public static class PaymentsSchemaInitializer
{
    private const string SchemaSql = """
        CREATE TABLE IF NOT EXISTS accounts (
            user_id         TEXT PRIMARY KEY,
            balance         NUMERIC(18, 2) NOT NULL CHECK (balance >= 0),
            version         BIGINT NOT NULL DEFAULT 0,
            created_at_utc  TIMESTAMPTZ NOT NULL,
            updated_at_utc  TIMESTAMPTZ NOT NULL
        );

        CREATE TABLE IF NOT EXISTS account_transactions (
            id              UUID PRIMARY KEY,
            user_id         TEXT NOT NULL REFERENCES accounts(user_id),
            order_id        UUID NULL,
            type            TEXT NOT NULL CHECK (type IN ('TOP_UP', 'DEBIT')),
            amount          NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
            balance_after   NUMERIC(18, 2) NOT NULL CHECK (balance_after >= 0),
            created_at_utc  TIMESTAMPTZ NOT NULL
        );

        -- Вторая линия защиты от двойного списания: один order_id можно списать максимум один раз.
        CREATE UNIQUE INDEX IF NOT EXISTS ux_account_transactions_order_id
            ON account_transactions (order_id)
            WHERE order_id IS NOT NULL;

        CREATE INDEX IF NOT EXISTS ix_account_transactions_user_created
            ON account_transactions (user_id, created_at_utc DESC);

        -- Фиксирует итог обработки каждого order_id (защита даже при другом message_id).
        CREATE TABLE IF NOT EXISTS payment_operations (
            order_id        UUID PRIMARY KEY,
            user_id         TEXT NOT NULL,
            amount          NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
            succeeded       BOOLEAN NOT NULL,
            failure_reason  TEXT NULL,
            created_at_utc  TIMESTAMPTZ NOT NULL
        );

        CREATE TABLE IF NOT EXISTS inbox_messages (
            message_id        UUID PRIMARY KEY,
            order_id          UUID NOT NULL,
            payload           TEXT NOT NULL,
            received_at_utc   TIMESTAMPTZ NOT NULL,
            status            TEXT NOT NULL CHECK (status IN ('PENDING', 'PROCESSED')),
            processed_at_utc  TIMESTAMPTZ NULL,
            locked_until_utc  TIMESTAMPTZ NULL,
            attempts          INT NOT NULL DEFAULT 0,
            last_error        TEXT NULL
        );

        CREATE INDEX IF NOT EXISTS ix_payments_inbox_pending
            ON inbox_messages (received_at_utc)
            WHERE status = 'PENDING';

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

        CREATE INDEX IF NOT EXISTS ix_payments_outbox_pending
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
                logger.LogInformation("Схема базы данных payments_db готова.");
                return;
            }
            catch (Exception ex) when (attempt < 20 && !ct.IsCancellationRequested)
            {
                logger.LogWarning(ex, "База payments_db ещё не готова (попытка {Attempt}/20), ждём...", attempt);
                await Task.Delay(TimeSpan.FromSeconds(1.5), ct);
            }
        }
    }
}
