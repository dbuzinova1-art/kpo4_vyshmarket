using System.Data;
using System.Text.Json;
using Npgsql;
using VyshMarket.Shared;

namespace VyshMarket.PaymentsService;

/// <summary>
/// PostgreSQL-адаптер для Payments Service:
/// - Compare-And-Swap (CAS) по полю version для безопасного параллельного изменения баланса;
/// - Transactional Inbox с уникальным message_id + уникальным order_id в журнале операций;
/// - Transactional Outbox в той же транзакции, что и списание.
/// </summary>
public sealed class PostgresPaymentStore : IPaymentStore
{
    private readonly string _connectionString;

    public PostgresPaymentStore(string connectionString)
    {
        _connectionString = connectionString;
    }

    public async Task<Account?> TryCreateAccountAsync(string userId, DateTime nowUtc, CancellationToken ct = default)
    {
        var normalizedUserId = userId.Trim();
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        const string sql = """
            INSERT INTO accounts (user_id, balance, version, created_at_utc, updated_at_utc)
            VALUES (@userId, 0.00, 0, @now, @now)
            ON CONFLICT (user_id) DO NOTHING;
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("userId", normalizedUserId);
        cmd.Parameters.AddWithValue("now", nowUtc);

        var rows = await cmd.ExecuteNonQueryAsync(ct);
        return rows == 1 ? new Account(normalizedUserId, 0m, 0, nowUtc, nowUtc) : null;
    }

    public async Task<Account?> GetAccountAsync(string userId, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        const string sql = """
            SELECT user_id, balance, version, created_at_utc, updated_at_utc
            FROM accounts
            WHERE user_id = @userId;
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("userId", userId.Trim());

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
            return null;

        return new Account(
            reader.GetString(0),
            reader.GetDecimal(1),
            reader.GetInt64(2),
            reader.GetDateTime(3),
            reader.GetDateTime(4));
    }

    public async Task<IReadOnlyList<AccountTransaction>> GetTransactionsAsync(string userId, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        const string sql = """
            SELECT id, user_id, order_id, type, amount, balance_after, created_at_utc
            FROM account_transactions
            WHERE user_id = @userId
            ORDER BY created_at_utc DESC;
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("userId", userId.Trim());

        var items = new List<AccountTransaction>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            items.Add(new AccountTransaction(
                reader.GetGuid(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetGuid(2),
                reader.GetString(3),
                reader.GetDecimal(4),
                reader.GetDecimal(5),
                reader.GetDateTime(6)));
        }

        return items;
    }

    public async Task<TopUpAttemptResult> TryTopUpCasOnceAsync(
        string userId,
        decimal amount,
        DateTime nowUtc,
        CancellationToken ct = default)
    {
        var normalizedUserId = userId.Trim();
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);

        bool accountExists;
        decimal currentBalance = 0m;
        long expectedVersion = 0;
        DateTime createdAtUtc = default;

        const string readSql = """
            SELECT balance, version, created_at_utc
            FROM accounts
            WHERE user_id = @userId;
            """;

        await using (var readCmd = new NpgsqlCommand(readSql, conn, tx))
        {
            readCmd.Parameters.AddWithValue("userId", normalizedUserId);
            await using var reader = await readCmd.ExecuteReaderAsync(ct);
            accountExists = await reader.ReadAsync(ct);
            if (accountExists)
            {
                currentBalance = reader.GetDecimal(0);
                expectedVersion = reader.GetInt64(1);
                createdAtUtc = reader.GetDateTime(2);
            }
        }

        // Откатываем транзакцию только ПОСЛЕ закрытия NpgsqlDataReader, чтобы не получить NpgsqlOperationInProgressException.
        if (!accountExists)
        {
            await tx.RollbackAsync(ct);
            return new TopUpAttemptResult(TopUpAttemptOutcome.AccountNotFound, null);
        }

        // Проверяем переполнение NUMERIC(18, 2) на каждой CAS-попытке, т. к. баланс мог измениться параллельно.
        if (amount > MoneyLimits.MaxAmount - currentBalance)
        {
            await tx.RollbackAsync(ct);
            MoneyLimits.ValidateTopUp(currentBalance, amount);
        }

        var newBalance = currentBalance + amount;
        var newVersion = expectedVersion + 1;

        // Атомарный CAS: обновление пройдёт только если version не успел измениться в параллельном запросе.
        const string casSql = """
            UPDATE accounts
            SET balance = @newBalance,
                version = @newVersion,
                updated_at_utc = @now
            WHERE user_id = @userId AND version = @expectedVersion;
            """;

        int updatedRows;
        await using (var casCmd = new NpgsqlCommand(casSql, conn, tx))
        {
            casCmd.Parameters.AddWithValue("newBalance", newBalance);
            casCmd.Parameters.AddWithValue("newVersion", newVersion);
            casCmd.Parameters.AddWithValue("now", nowUtc);
            casCmd.Parameters.AddWithValue("userId", normalizedUserId);
            casCmd.Parameters.AddWithValue("expectedVersion", expectedVersion);
            updatedRows = await casCmd.ExecuteNonQueryAsync(ct);
        }

        if (updatedRows == 0)
        {
            await tx.RollbackAsync(ct);
            return new TopUpAttemptResult(TopUpAttemptOutcome.CasConflict, null);
        }

        const string insertTxSql = """
            INSERT INTO account_transactions (id, user_id, order_id, type, amount, balance_after, created_at_utc)
            VALUES (@id, @userId, NULL, @type, @amount, @balanceAfter, @now);
            """;

        await using (var insertTxCmd = new NpgsqlCommand(insertTxSql, conn, tx))
        {
            insertTxCmd.Parameters.AddWithValue("id", Guid.NewGuid());
            insertTxCmd.Parameters.AddWithValue("userId", normalizedUserId);
            insertTxCmd.Parameters.AddWithValue("type", AccountTransaction.TopUpType);
            insertTxCmd.Parameters.AddWithValue("amount", amount);
            insertTxCmd.Parameters.AddWithValue("balanceAfter", newBalance);
            insertTxCmd.Parameters.AddWithValue("now", nowUtc);
            await insertTxCmd.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
        return new TopUpAttemptResult(
            TopUpAttemptOutcome.Succeeded,
            new Account(normalizedUserId, newBalance, newVersion, createdAtUtc, nowUtc));
    }

    public async Task<bool> TryEnqueueInboxAsync(InboxMessage message, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        const string sql = """
            INSERT INTO inbox_messages (message_id, order_id, payload, received_at_utc, status, attempts)
            VALUES (@messageId, @orderId, @payload, @receivedAtUtc, 'PENDING', 0)
            ON CONFLICT (message_id) DO NOTHING;
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("messageId", message.MessageId);
        cmd.Parameters.AddWithValue("orderId", message.OrderId);
        cmd.Parameters.AddWithValue("payload", message.Payload);
        cmd.Parameters.AddWithValue("receivedAtUtc", message.ReceivedAtUtc);

        var rows = await cmd.ExecuteNonQueryAsync(ct);
        return rows == 1;
    }

    public async Task<IReadOnlyList<InboxMessage>> ClaimPendingInboxAsync(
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
            SELECT message_id, order_id, payload, received_at_utc, attempts
            FROM inbox_messages
            WHERE status = 'PENDING'
              AND (locked_until_utc IS NULL OR locked_until_utc <= @now)
            ORDER BY received_at_utc ASC
            LIMIT @batchSize
            FOR UPDATE SKIP LOCKED;
            """;

        var batch = new List<InboxMessage>();
        await using (var selectCmd = new NpgsqlCommand(selectSql, conn, tx))
        {
            selectCmd.Parameters.AddWithValue("now", now);
            selectCmd.Parameters.AddWithValue("batchSize", batchSize);

            await using var reader = await selectCmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                batch.Add(new InboxMessage(
                    reader.GetGuid(0),
                    reader.GetGuid(1),
                    reader.GetString(2),
                    reader.GetDateTime(3),
                    reader.GetInt32(4)));
            }
        }

        if (batch.Count > 0)
        {
            const string lockSql = """
                UPDATE inbox_messages
                SET locked_until_utc = @leaseUntil
                WHERE message_id = ANY(@ids);
                """;

            await using var lockCmd = new NpgsqlCommand(lockSql, conn, tx);
            lockCmd.Parameters.AddWithValue("leaseUntil", leaseUntil);
            lockCmd.Parameters.AddWithValue("ids", batch.Select(m => m.MessageId).ToArray());
            await lockCmd.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
        return batch;
    }

    public async Task<PaymentAttemptResult> TryProcessInboxPaymentCasOnceAsync(
        Guid messageId,
        OrderPaymentRequestedMessage command,
        DateTime nowUtc,
        CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);

        try
        {
            // 1. Проверяем статус строки Inbox под блокировкой: если уже PROCESSED, ничего не делаем.
            string? inboxStatus;
            const string lockInboxSql = """
                SELECT status
                FROM inbox_messages
                WHERE message_id = @messageId
                FOR UPDATE;
                """;

            await using (var cmd = new NpgsqlCommand(lockInboxSql, conn, tx))
            {
                cmd.Parameters.AddWithValue("messageId", messageId);
                inboxStatus = (string?)await cmd.ExecuteScalarAsync(ct);
            }

            if (inboxStatus is null || inboxStatus == "PROCESSED")
            {
                await tx.CommitAsync(ct);
                return new PaymentAttemptResult(PaymentAttemptOutcome.AlreadyProcessed, false, null);
            }

            // 2. Вторая линия идемпотентности: проверяем, не обрабатывали ли мы уже этот order_id раньше.
            const string checkOrderOpSql = """
                SELECT succeeded, failure_reason
                FROM payment_operations
                WHERE order_id = @orderId;
                """;

            bool alreadyRecorded = false;
            bool recordedSuccess = false;
            string? recordedReason = null;

            await using (var cmd = new NpgsqlCommand(checkOrderOpSql, conn, tx))
            {
                cmd.Parameters.AddWithValue("orderId", command.OrderId);
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                if (await reader.ReadAsync(ct))
                {
                    alreadyRecorded = true;
                    recordedSuccess = reader.GetBoolean(0);
                    recordedReason = reader.IsDBNull(1) ? null : reader.GetString(1);
                }
            }

            if (alreadyRecorded)
            {
                await MarkInboxProcessedAsync(conn, tx, messageId, nowUtc, ct);
                await tx.CommitAsync(ct);
                return new PaymentAttemptResult(PaymentAttemptOutcome.AlreadyProcessed, recordedSuccess, recordedReason);
            }

            // 3. Читаем счёт пользователя (без FOR UPDATE — конкурентность разруливается через CAS по version).
            bool accountExists = false;
            decimal currentBalance = 0m;
            long expectedVersion = 0;

            const string readAccountSql = """
                SELECT balance, version
                FROM accounts
                WHERE user_id = @userId;
                """;

            await using (var cmd = new NpgsqlCommand(readAccountSql, conn, tx))
            {
                cmd.Parameters.AddWithValue("userId", command.UserId.Trim());
                await using var reader = await cmd.ExecuteReaderAsync(ct);
                if (await reader.ReadAsync(ct))
                {
                    accountExists = true;
                    currentBalance = reader.GetDecimal(0);
                    expectedVersion = reader.GetInt64(1);
                }
            }

            bool succeeded;
            string? failureReason;

            if (!accountExists)
            {
                succeeded = false;
                failureReason = PaymentFailureReasons.AccountNotFound;
            }
            else if (currentBalance < command.Amount)
            {
                succeeded = false;
                failureReason = PaymentFailureReasons.InsufficientFunds;
            }
            else
            {
                var newBalance = currentBalance - command.Amount;
                var newVersion = expectedVersion + 1;

                // Атомарный CAS: списываем только если version совпал и денег всё ещё хватает.
                const string casDebitSql = """
                    UPDATE accounts
                    SET balance = @newBalance,
                        version = @newVersion,
                        updated_at_utc = @now
                    WHERE user_id = @userId
                      AND version = @expectedVersion
                      AND balance >= @amount;
                    """;

                int updatedRows;
                await using (var casCmd = new NpgsqlCommand(casDebitSql, conn, tx))
                {
                    casCmd.Parameters.AddWithValue("newBalance", newBalance);
                    casCmd.Parameters.AddWithValue("newVersion", newVersion);
                    casCmd.Parameters.AddWithValue("now", nowUtc);
                    casCmd.Parameters.AddWithValue("userId", command.UserId.Trim());
                    casCmd.Parameters.AddWithValue("expectedVersion", expectedVersion);
                    casCmd.Parameters.AddWithValue("amount", command.Amount);
                    updatedRows = await casCmd.ExecuteNonQueryAsync(ct);
                }

                if (updatedRows == 0)
                {
                    await tx.RollbackAsync(ct);
                    return new PaymentAttemptResult(PaymentAttemptOutcome.CasConflict, false, null);
                }

                const string insertLedgerSql = """
                    INSERT INTO account_transactions (id, user_id, order_id, type, amount, balance_after, created_at_utc)
                    VALUES (@id, @userId, @orderId, @type, @amount, @balanceAfter, @now);
                    """;

                await using (var ledgerCmd = new NpgsqlCommand(insertLedgerSql, conn, tx))
                {
                    ledgerCmd.Parameters.AddWithValue("id", Guid.NewGuid());
                    ledgerCmd.Parameters.AddWithValue("userId", command.UserId.Trim());
                    ledgerCmd.Parameters.AddWithValue("orderId", command.OrderId);
                    ledgerCmd.Parameters.AddWithValue("type", AccountTransaction.DebitType);
                    ledgerCmd.Parameters.AddWithValue("amount", command.Amount);
                    ledgerCmd.Parameters.AddWithValue("balanceAfter", newBalance);
                    ledgerCmd.Parameters.AddWithValue("now", nowUtc);
                    await ledgerCmd.ExecuteNonQueryAsync(ct);
                }

                succeeded = true;
                failureReason = null;
            }

            // 4. Фиксируем результат по order_id (уникальность order_id защищает от гонки двух разных message_id).
            const string insertOpSql = """
                INSERT INTO payment_operations (order_id, user_id, amount, succeeded, failure_reason, created_at_utc)
                VALUES (@orderId, @userId, @amount, @succeeded, @failureReason, @now);
                """;

            await using (var opCmd = new NpgsqlCommand(insertOpSql, conn, tx))
            {
                opCmd.Parameters.AddWithValue("orderId", command.OrderId);
                opCmd.Parameters.AddWithValue("userId", command.UserId.Trim());
                opCmd.Parameters.AddWithValue("amount", command.Amount);
                opCmd.Parameters.AddWithValue("succeeded", succeeded);
                opCmd.Parameters.AddWithValue("failureReason", (object?)failureReason ?? DBNull.Value);
                opCmd.Parameters.AddWithValue("now", nowUtc);
                await opCmd.ExecuteNonQueryAsync(ct);
            }

            // 5. Transactional Outbox (часть 1): записываем событие статуса оплаты в той же транзакции.
            var outboxMessageId = Guid.NewGuid();
            var resultEvent = new PaymentResultMessage(
                outboxMessageId,
                command.OrderId,
                command.UserId.Trim(),
                succeeded,
                failureReason,
                nowUtc);

            const string insertOutboxSql = """
                INSERT INTO outbox_messages (id, routing_key, payload, created_at_utc, attempts)
                VALUES (@id, @routingKey, @payload, @now, 0);
                """;

            await using (var outboxCmd = new NpgsqlCommand(insertOutboxSql, conn, tx))
            {
                outboxCmd.Parameters.AddWithValue("id", outboxMessageId);
                outboxCmd.Parameters.AddWithValue("routingKey", QueueNames.PaymentResultRoutingKey);
                outboxCmd.Parameters.AddWithValue("payload", JsonSerializer.Serialize(resultEvent));
                outboxCmd.Parameters.AddWithValue("now", nowUtc);
                await outboxCmd.ExecuteNonQueryAsync(ct);
            }

            // 6. Помечаем Inbox-сообщение обработанным.
            await MarkInboxProcessedAsync(conn, tx, messageId, nowUtc, ct);

            await tx.CommitAsync(ct);
            return new PaymentAttemptResult(PaymentAttemptOutcome.Completed, succeeded, failureReason);
        }
        catch (PostgresException ex) when (
            ex.SqlState == PostgresErrorCodes.UniqueViolation
            && (ex.ConstraintName == "payment_operations_pkey"
                || ex.ConstraintName == "ux_account_transactions_order_id"))
        {
            await tx.RollbackAsync(ct);
            // Параллельная вставка того же order_id: повторный проход сразу увидит запись в payment_operations.
            return new PaymentAttemptResult(PaymentAttemptOutcome.CasConflict, false, null);
        }
    }

    public async Task RecordInboxFailureAsync(
        Guid messageId,
        string error,
        DateTime nextRetryAtUtc,
        CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(_connectionString);
        await conn.OpenAsync(ct);

        const string sql = """
            UPDATE inbox_messages
            SET attempts = attempts + 1,
                last_error = @error,
                locked_until_utc = @nextRetryAtUtc
            WHERE message_id = @messageId AND status = 'PENDING';
            """;

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("messageId", messageId);
        cmd.Parameters.AddWithValue("error", error.Length > 500 ? error[..500] : error);
        cmd.Parameters.AddWithValue("nextRetryAtUtc", nextRetryAtUtc);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<IReadOnlyList<PaymentOutboxMessage>> ClaimPendingOutboxAsync(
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

        var batch = new List<PaymentOutboxMessage>();
        await using (var selectCmd = new NpgsqlCommand(selectSql, conn, tx))
        {
            selectCmd.Parameters.AddWithValue("now", now);
            selectCmd.Parameters.AddWithValue("batchSize", batchSize);

            await using var reader = await selectCmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                batch.Add(new PaymentOutboxMessage(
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

    private static async Task MarkInboxProcessedAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid messageId,
        DateTime nowUtc,
        CancellationToken ct)
    {
        const string sql = """
            UPDATE inbox_messages
            SET status = 'PROCESSED',
                processed_at_utc = @now,
                locked_until_utc = NULL,
                last_error = NULL
            WHERE message_id = @messageId;
            """;

        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        cmd.Parameters.AddWithValue("now", nowUtc);
        cmd.Parameters.AddWithValue("messageId", messageId);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
