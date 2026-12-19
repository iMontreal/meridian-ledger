using System.Data;
using System.Globalization;
using System.Text.Json;
using MeridianLedger.Core.Abstractions;
using MeridianLedger.Core.Domain;
using Microsoft.Data.Sqlite;

namespace MeridianLedger.Infrastructure;

public sealed class SqliteLedgerStore : ILedgerStore
{
    private readonly string _connectionString;
    private readonly SemaphoreSlim _gate = new(1, 1);

    public SqliteLedgerStore(string? databasePath = null)
    {
        string full = Path.GetFullPath(databasePath ?? DefaultDatabasePath);
        Directory.CreateDirectory(Path.GetDirectoryName(full)!);

        _connectionString = new SqliteConnectionStringBuilder
        {
            DataSource = full,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Pooling = true,
            DefaultTimeout = 15
        }.ToString();
    }

    public static string DefaultDatabasePath => Path.Combine(
        Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
        "MeridianLedger",
        "ledger.db");

    public string ProviderName => "SQLite WAL (Serializable)";

    public void EnsureInitializedAndSeeded()
    {
        _gate.Wait();
        try
        {
            using var conn = Open();
            using var ddl = conn.CreateCommand();
            ddl.CommandText = """
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=NORMAL;
                CREATE TABLE IF NOT EXISTS LedgerAccounts (
                    AccountId TEXT PRIMARY KEY,
                    OwnerName TEXT NOT NULL,
                    Kind INTEGER NOT NULL,
                    BalanceKurus INTEGER NOT NULL,
                    HeldKurus INTEGER NOT NULL,
                    Version INTEGER NOT NULL,
                    AllowNegative INTEGER NOT NULL,
                    UpdatedAtUtc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS JournalEntries (
                    EntryId TEXT PRIMARY KEY,
                    CorrelationId TEXT NOT NULL,
                    EntryType TEXT NOT NULL,
                    CreatedAtUtc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS JournalPostings (
                    Id INTEGER PRIMARY KEY AUTOINCREMENT,
                    EntryId TEXT NOT NULL,
                    AccountId TEXT NOT NULL,
                    DebitKurus INTEGER NOT NULL,
                    CreditKurus INTEGER NOT NULL,
                    Memo TEXT NOT NULL,
                    FOREIGN KEY(EntryId) REFERENCES JournalEntries(EntryId)
                );
                CREATE TABLE IF NOT EXISTS SettlementSagas (
                    SagaId TEXT PRIMARY KEY,
                    IdempotencyKey TEXT NOT NULL UNIQUE,
                    PayerAccountId TEXT NOT NULL,
                    MerchantAccountId TEXT NOT NULL,
                    AmountKurus INTEGER NOT NULL,
                    FeeKurus INTEGER NOT NULL,
                    Status INTEGER NOT NULL,
                    RetryCount INTEGER NOT NULL,
                    LastError TEXT NULL,
                    CreatedAtUtc TEXT NOT NULL,
                    UpdatedAtUtc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS OutboxMessages (
                    SequenceId INTEGER PRIMARY KEY AUTOINCREMENT,
                    MessageId TEXT NOT NULL UNIQUE,
                    EventType TEXT NOT NULL,
                    AggregateId TEXT NOT NULL,
                    PayloadJson TEXT NOT NULL,
                    Status INTEGER NOT NULL,
                    AttemptCount INTEGER NOT NULL,
                    NextAttemptAtUtc TEXT NOT NULL,
                    CreatedAtUtc TEXT NOT NULL,
                    PublishedAtUtc TEXT NULL,
                    LastError TEXT NULL
                );
                CREATE TABLE IF NOT EXISTS InboxProcessed (
                    MessageId TEXT NOT NULL,
                    ConsumerName TEXT NOT NULL,
                    ProcessedAtUtc TEXT NOT NULL,
                    PRIMARY KEY (MessageId, ConsumerName)
                );
                CREATE TABLE IF NOT EXISTS IdempotencyRecords (
                    IdempotencyKey TEXT PRIMARY KEY,
                    RequestHash TEXT NOT NULL,
                    StatusCode INTEGER NOT NULL,
                    ResponseJson TEXT NOT NULL,
                    CreatedAtUtc TEXT NOT NULL
                );
                """;
            ddl.ExecuteNonQuery();

            using var chk = conn.CreateCommand();
            chk.CommandText = "SELECT COUNT(1) FROM LedgerAccounts;";
            long count = Convert.ToInt64(chk.ExecuteScalar(), CultureInfo.InvariantCulture);
            if (count > 0) return;

            using var tx = conn.BeginTransaction(IsolationLevel.Serializable);
            DateTime now = DateTime.UtcNow;

            SeedAccount(conn, tx, "SYSTEM-VAULT", "Merkez İhraç Havuzu", AccountKind.Asset, -10_000_000_00L, allowNegative: true, now);
            SeedAccount(conn, tx, "WALLET-ATLAS", "Atlas Lojistik Cüzdanı", AccountKind.Liability, 4_000_000_00L, allowNegative: false, now);
            SeedAccount(conn, tx, "WALLET-MARMARA", "Marmara Sanayi Cüzdanı", AccountKind.Liability, 4_000_000_00L, allowNegative: false, now);
            SeedAccount(conn, tx, "WALLET-EGE", "Ege Gıda Cüzdanı", AccountKind.Liability, 2_000_000_00L, allowNegative: false, now);
            SeedAccount(conn, tx, "ESCROW-CLEARING", "Dağıtık Takas Emaneti", AccountKind.Escrow, 0L, allowNegative: false, now);
            SeedAccount(conn, tx, "MERCHANT-KARTAL", "Kartal Tedarik A.Ş.", AccountKind.Liability, 0L, allowNegative: false, now);
            SeedAccount(conn, tx, "MERCHANT-TEKNOPARK", "Teknopark Bulut A.Ş.", AccountKind.Liability, 0L, allowNegative: false, now);
            SeedAccount(conn, tx, "PLATFORM-FEE", "Meridian Takas Komisyonu", AccountKind.Revenue, 0L, allowNegative: false, now);

            InsertBalancedJournal(conn, tx, "JRN-SEED-0001", "GENESIS", "GENESIS_ISSUE", now,
            [
                new PostingLine("SYSTEM-VAULT", 0, 10_000_000_00L, "Başlangıç likidite ihracı"),
                new PostingLine("WALLET-ATLAS", 4_000_000_00L, 0, "Atlas açılış bakiyesi"),
                new PostingLine("WALLET-MARMARA", 4_000_000_00L, 0, "Marmara açılış bakiyesi"),
                new PostingLine("WALLET-EGE", 2_000_000_00L, 0, "Ege açılış bakiyesi")
            ]);

            tx.Commit();
        }
        finally
        {
            _gate.Release();
        }
    }

    public StartSettlementResult StartSettlementSaga(string idempotencyKey, string requestHash, StartSettlementRequest request)
    {
        if (string.IsNullOrWhiteSpace(idempotencyKey))
            throw new LedgerDomainException("Idempotency-Key başlığı zorunludur.", 400, "MISSING_IDEMPOTENCY_KEY");
        if (request.AmountKurus <= 0)
            throw new LedgerDomainException("Transfer tutarı pozitif kuruş olmalıdır.", 400, "INVALID_AMOUNT");
        if (request.FeeKurus < 0 || request.FeeKurus >= request.AmountKurus)
            throw new LedgerDomainException("Komisyon tutarı 0 ile transfer tutarı arasında olmalıdır.", 400, "INVALID_FEE");

        string payerId = request.PayerAccountId.Trim().ToUpperInvariant();
        string merchantId = request.MerchantAccountId.Trim().ToUpperInvariant();
        if (payerId == merchantId || payerId == "ESCROW-CLEARING" || merchantId == "ESCROW-CLEARING")
            throw new LedgerDomainException("Gönderici ve alıcı hesapları geçersiz veya aynı.", 400, "INVALID_ACCOUNTS");

        _gate.Wait();
        try
        {
            using var conn = Open();
            using var tx = conn.BeginTransaction(IsolationLevel.Serializable);

            using (var idCmd = conn.CreateCommand())
            {
                idCmd.Transaction = tx;
                idCmd.CommandText = "SELECT RequestHash, StatusCode, ResponseJson FROM IdempotencyRecords WHERE IdempotencyKey = @k;";
                idCmd.Parameters.AddWithValue("@k", idempotencyKey.Trim());
                using var r = idCmd.ExecuteReader();
                if (r.Read())
                {
                    string existingHash = r.GetString(0);
                    if (!string.Equals(existingHash, requestHash, StringComparison.Ordinal))
                    {
                        throw new LedgerDomainException($"Idempotency-Key '{idempotencyKey}' farklı bir işlem yükü ile yeniden kullanıldı.", 409, "IDEMPOTENCY_CONFLICT");
                    }
                    var cachedSaga = JsonSerializer.Deserialize<SettlementSagaRecord>(r.GetString(2), LedgerJson.Options)!;
                    return new StartSettlementResult(cachedSaga, ReplayedFromIdempotency: true, r.GetInt32(1));
                }
            }

            var accounts = LoadAccountsOrdered(conn, tx, [payerId, merchantId, "ESCROW-CLEARING"]);
            if (!accounts.TryGetValue(payerId, out var payer))
                throw new LedgerDomainException($"Gönderici hesap bulunamadı: {payerId}", 404, "ACCOUNT_NOT_FOUND");
            if (!accounts.ContainsKey(merchantId))
                throw new LedgerDomainException($"Alıcı hesap bulunamadı: {merchantId}", 404, "ACCOUNT_NOT_FOUND");
            if (!accounts.TryGetValue("ESCROW-CLEARING", out var escrow))
                throw new LedgerDomainException("ESCROW-CLEARING hesabı eksik.", 500, "MISSING_ESCROW");

            if (!payer.AllowNegative && payer.BalanceKurus < request.AmountKurus)
            {
                throw new LedgerDomainException(
                    $"Yetersiz bakiye ({payerId}): mevcut {payer.BalanceKurus / 100m:N2} TL, istenen {request.AmountKurus / 100m:N2} TL.",
                    409,
                    "INSUFFICIENT_FUNDS");
            }

            DateTime now = DateTime.UtcNow;
            string sagaId = $"SAGA-{Guid.NewGuid().ToString("N")[..12].ToUpperInvariant()}";
            string msgId = $"MSG-{Guid.NewGuid().ToString("N")[..12].ToUpperInvariant()}";
            string jrnId = $"JRN-{Guid.NewGuid().ToString("N")[..12].ToUpperInvariant()}";

            UpdateAccountWithCas(conn, tx, payer.AccountId, checked(payer.BalanceKurus - request.AmountKurus), checked(payer.HeldKurus + request.AmountKurus), payer.Version, now);
            UpdateAccountWithCas(conn, tx, escrow.AccountId, checked(escrow.BalanceKurus + request.AmountKurus), escrow.HeldKurus, escrow.Version, now);

            InsertBalancedJournal(conn, tx, jrnId, sagaId, "RESERVE_FUNDS", now,
            [
                new PostingLine(payer.AccountId, 0, request.AmountKurus, $"Bloke çıkış -> {sagaId}"),
                new PostingLine(escrow.AccountId, request.AmountKurus, 0, $"Emanet giriş <- {sagaId}")
            ]);

            var saga = new SettlementSagaRecord(
                sagaId, idempotencyKey.Trim(), payer.AccountId, merchantId,
                request.AmountKurus, request.FeeKurus, SagaStatus.FundsReserved,
                0, null, now, now);

            using (var sCmd = conn.CreateCommand())
            {
                sCmd.Transaction = tx;
                sCmd.CommandText = """
                    INSERT INTO SettlementSagas (SagaId, IdempotencyKey, PayerAccountId, MerchantAccountId, AmountKurus, FeeKurus, Status, RetryCount, LastError, CreatedAtUtc, UpdatedAtUtc)
                    VALUES (@id, @ik, @p, @m, @amt, @fee, @st, 0, NULL, @cr, @up);
                    """;
                sCmd.Parameters.AddWithValue("@id", saga.SagaId);
                sCmd.Parameters.AddWithValue("@ik", saga.IdempotencyKey);
                sCmd.Parameters.AddWithValue("@p", saga.PayerAccountId);
                sCmd.Parameters.AddWithValue("@m", saga.MerchantAccountId);
                sCmd.Parameters.AddWithValue("@amt", saga.AmountKurus);
                sCmd.Parameters.AddWithValue("@fee", saga.FeeKurus);
                sCmd.Parameters.AddWithValue("@st", (int)saga.Status);
                sCmd.Parameters.AddWithValue("@cr", saga.CreatedAtUtc.ToString("O"));
                sCmd.Parameters.AddWithValue("@up", saga.UpdatedAtUtc.ToString("O"));
                sCmd.ExecuteNonQuery();
            }

            var evt = new SettlementRequestedEvent(msgId, saga.SagaId, saga.PayerAccountId, saga.MerchantAccountId, saga.AmountKurus, saga.FeeKurus);
            string payloadJson = JsonSerializer.Serialize(evt, LedgerJson.Options);

            using (var oCmd = conn.CreateCommand())
            {
                oCmd.Transaction = tx;
                oCmd.CommandText = """
                    INSERT INTO OutboxMessages (MessageId, EventType, AggregateId, PayloadJson, Status, AttemptCount, NextAttemptAtUtc, CreatedAtUtc, PublishedAtUtc, LastError)
                    VALUES (@mid, 'SettlementRequested', @agg, @pay, 0, 0, @next, @cr, NULL, NULL);
                    """;
                oCmd.Parameters.AddWithValue("@mid", msgId);
                oCmd.Parameters.AddWithValue("@agg", saga.SagaId);
                oCmd.Parameters.AddWithValue("@pay", payloadJson);
                oCmd.Parameters.AddWithValue("@next", now.ToString("O"));
                oCmd.Parameters.AddWithValue("@cr", now.ToString("O"));
                oCmd.ExecuteNonQuery();
            }

            using (var iCmd = conn.CreateCommand())
            {
                iCmd.Transaction = tx;
                iCmd.CommandText = "INSERT INTO IdempotencyRecords (IdempotencyKey, RequestHash, StatusCode, ResponseJson, CreatedAtUtc) VALUES (@k, @h, 202, @res, @dt);";
                iCmd.Parameters.AddWithValue("@k", saga.IdempotencyKey);
                iCmd.Parameters.AddWithValue("@h", requestHash);
                iCmd.Parameters.AddWithValue("@res", JsonSerializer.Serialize(saga, LedgerJson.Options));
                iCmd.Parameters.AddWithValue("@dt", now.ToString("O"));
                iCmd.ExecuteNonQuery();
            }

            tx.Commit();
            return new StartSettlementResult(saga, ReplayedFromIdempotency: false, 202);
        }
        finally
        {
            _gate.Release();
        }
    }

    public IReadOnlyList<OutboxMessageRecord> ClaimPendingOutboxBatch(int maxCount, DateTime nowUtc)
    {
        _gate.Wait();
        try
        {
            using var conn = Open();
            using var tx = conn.BeginTransaction(IsolationLevel.Serializable);

            var claimed = new List<OutboxMessageRecord>();
            using (var sel = conn.CreateCommand())
            {
                sel.Transaction = tx;
                sel.CommandText = """
                    SELECT SequenceId, MessageId, EventType, AggregateId, PayloadJson, Status, AttemptCount, NextAttemptAtUtc, CreatedAtUtc, PublishedAtUtc, LastError
                    FROM OutboxMessages
                    WHERE Status = 0 AND NextAttemptAtUtc <= @now
                    ORDER BY SequenceId ASC
                    LIMIT @lim;
                    """;
                sel.Parameters.AddWithValue("@now", nowUtc.ToString("O"));
                sel.Parameters.AddWithValue("@lim", maxCount);
                using var r = sel.ExecuteReader();
                while (r.Read()) claimed.Add(ReadOutbox(r));
            }

            if (claimed.Count > 0)
            {
                string leaseUntil = nowUtc.AddSeconds(15).ToString("O");
                foreach (var msg in claimed)
                {
                    using var upd = conn.CreateCommand();
                    upd.Transaction = tx;
                    upd.CommandText = "UPDATE OutboxMessages SET NextAttemptAtUtc = @lease WHERE SequenceId = @seq;";
                    upd.Parameters.AddWithValue("@lease", leaseUntil);
                    upd.Parameters.AddWithValue("@seq", msg.SequenceId);
                    upd.ExecuteNonQuery();
                }
            }

            tx.Commit();
            return claimed;
        }
        finally
        {
            _gate.Release();
        }
    }

    public void MarkOutboxPublished(long sequenceId, DateTime publishedAtUtc)
    {
        _gate.Wait();
        try
        {
            using var conn = Open();
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "UPDATE OutboxMessages SET Status = 1, PublishedAtUtc = @pub, LastError = NULL WHERE SequenceId = @seq;";
            cmd.Parameters.AddWithValue("@pub", publishedAtUtc.ToString("O"));
            cmd.Parameters.AddWithValue("@seq", sequenceId);
            cmd.ExecuteNonQuery();
        }
        finally
        {
            _gate.Release();
        }
    }

    public void ScheduleOutboxRetryOrDeadLetter(long sequenceId, string error, DateTime nowUtc, int maxAttempts = 4)
    {
        _gate.Wait();
        try
        {
            using var conn = Open();
            using var tx = conn.BeginTransaction(IsolationLevel.Serializable);

            int attempts = 0;
            string? aggId = null;
            using (var sel = conn.CreateCommand())
            {
                sel.Transaction = tx;
                sel.CommandText = "SELECT AttemptCount, AggregateId FROM OutboxMessages WHERE SequenceId = @seq;";
                sel.Parameters.AddWithValue("@seq", sequenceId);
                using var r = sel.ExecuteReader();
                if (!r.Read()) return;
                attempts = r.GetInt32(0) + 1;
                aggId = r.GetString(1);
            }

            bool isDead = attempts >= maxAttempts;
            DateTime nextAt = nowUtc.AddMilliseconds(Math.Min(4000, 150 * (1 << Math.Min(attempts, 5))));

            using (var upd = conn.CreateCommand())
            {
                upd.Transaction = tx;
                upd.CommandText = """
                    UPDATE OutboxMessages
                    SET AttemptCount = @att, Status = @st, NextAttemptAtUtc = @next, LastError = @err
                    WHERE SequenceId = @seq;
                    """;
                upd.Parameters.AddWithValue("@att", attempts);
                upd.Parameters.AddWithValue("@st", isDead ? (int)OutboxStatus.DeadLetter : (int)OutboxStatus.Pending);
                upd.Parameters.AddWithValue("@next", nextAt.ToString("O"));
                upd.Parameters.AddWithValue("@err", error);
                upd.Parameters.AddWithValue("@seq", sequenceId);
                upd.ExecuteNonQuery();
            }

            if (!string.IsNullOrWhiteSpace(aggId))
            {
                using var sUpd = conn.CreateCommand();
                sUpd.Transaction = tx;
                sUpd.CommandText = "UPDATE SettlementSagas SET RetryCount = @rc, LastError = @err, Status = COALESCE(NULLIF(@dst, -1), Status), UpdatedAtUtc = @up WHERE SagaId = @id AND Status = 0;";
                sUpd.Parameters.AddWithValue("@rc", attempts);
                sUpd.Parameters.AddWithValue("@err", error);
                sUpd.Parameters.AddWithValue("@dst", isDead ? (int)SagaStatus.DeadLettered : -1);
                sUpd.Parameters.AddWithValue("@up", nowUtc.ToString("O"));
                sUpd.Parameters.AddWithValue("@id", aggId);
                sUpd.ExecuteNonQuery();
            }

            tx.Commit();
        }
        finally
        {
            _gate.Release();
        }
    }

    public int ReplayDeadLetter(long? sequenceId = null)
    {
        _gate.Wait();
        try
        {
            using var conn = Open();
            using var tx = conn.BeginTransaction(IsolationLevel.Serializable);
            string nowStr = DateTime.UtcNow.ToString("O");

            using var cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = sequenceId.HasValue
                ? "UPDATE OutboxMessages SET Status = 0, AttemptCount = 0, NextAttemptAtUtc = @now, LastError = NULL WHERE SequenceId = @seq AND Status = 2;"
                : "UPDATE OutboxMessages SET Status = 0, AttemptCount = 0, NextAttemptAtUtc = @now, LastError = NULL WHERE Status = 2;";
            cmd.Parameters.AddWithValue("@now", nowStr);
            if (sequenceId.HasValue) cmd.Parameters.AddWithValue("@seq", sequenceId.Value);
            int affected = cmd.ExecuteNonQuery();

            using var sCmd = conn.CreateCommand();
            sCmd.Transaction = tx;
            sCmd.CommandText = sequenceId.HasValue
                ? "UPDATE SettlementSagas SET Status = 0, LastError = NULL, UpdatedAtUtc = @now WHERE Status = 4 AND SagaId IN (SELECT AggregateId FROM OutboxMessages WHERE SequenceId = @seq);"
                : "UPDATE SettlementSagas SET Status = 0, LastError = NULL, UpdatedAtUtc = @now WHERE Status = 4;";
            sCmd.Parameters.AddWithValue("@now", nowStr);
            if (sequenceId.HasValue) sCmd.Parameters.AddWithValue("@seq", sequenceId.Value);
            sCmd.ExecuteNonQuery();

            tx.Commit();
            return affected;
        }
        finally
        {
            _gate.Release();
        }
    }

    public bool TryBeginInboxProcessing(string messageId, string consumerName)
    {
        _gate.Wait();
        try
        {
            using var conn = Open();
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "INSERT OR IGNORE INTO InboxProcessed (MessageId, ConsumerName, ProcessedAtUtc) VALUES (@mid, @c, @dt);";
            cmd.Parameters.AddWithValue("@mid", messageId);
            cmd.Parameters.AddWithValue("@c", consumerName);
            cmd.Parameters.AddWithValue("@dt", DateTime.UtcNow.ToString("O"));
            return cmd.ExecuteNonQuery() == 1;
        }
        finally
        {
            _gate.Release();
        }
    }

    public void CompleteSettlementSuccess(string sagaId, string messageId, string consumerName)
    {
        _gate.Wait();
        try
        {
            using var conn = Open();
            using var tx = conn.BeginTransaction(IsolationLevel.Serializable);

            SettlementSagaRecord? saga = GetSagaById(conn, tx, sagaId);
            if (saga is null || (saga.Status != SagaStatus.FundsReserved && saga.Status != SagaStatus.DeadLettered))
            {
                return;
            }

            var accounts = LoadAccountsOrdered(conn, tx, [saga.PayerAccountId, saga.MerchantAccountId, "ESCROW-CLEARING", "PLATFORM-FEE"]);
            var payer = accounts[saga.PayerAccountId];
            var merchant = accounts[saga.MerchantAccountId];
            var escrow = accounts["ESCROW-CLEARING"];
            var feeAcct = accounts["PLATFORM-FEE"];

            DateTime now = DateTime.UtcNow;
            long netMerchant = checked(saga.AmountKurus - saga.FeeKurus);

            UpdateAccountWithCas(conn, tx, payer.AccountId, payer.BalanceKurus, Math.Max(0, payer.HeldKurus - saga.AmountKurus), payer.Version, now);
            UpdateAccountWithCas(conn, tx, escrow.AccountId, checked(escrow.BalanceKurus - saga.AmountKurus), escrow.HeldKurus, escrow.Version, now);
            UpdateAccountWithCas(conn, tx, merchant.AccountId, checked(merchant.BalanceKurus + netMerchant), merchant.HeldKurus, merchant.Version, now);
            if (saga.FeeKurus > 0)
            {
                UpdateAccountWithCas(conn, tx, feeAcct.AccountId, checked(feeAcct.BalanceKurus + saga.FeeKurus), feeAcct.HeldKurus, feeAcct.Version, now);
            }

            var lines = new List<PostingLine>
            {
                new(escrow.AccountId, 0, saga.AmountKurus, $"Takas çözümü <- {saga.SagaId}"),
                new(merchant.AccountId, netMerchant, 0, $"Üye işyeri hakedişi -> {saga.SagaId}")
            };
            if (saga.FeeKurus > 0)
            {
                lines.Add(new PostingLine(feeAcct.AccountId, saga.FeeKurus, 0, $"Takas komisyonu -> {saga.SagaId}"));
            }

            InsertBalancedJournal(conn, tx, $"JRN-{Guid.NewGuid().ToString("N")[..12].ToUpperInvariant()}", saga.SagaId, "SETTLEMENT_COMPLETE", now, lines);

            using var sCmd = conn.CreateCommand();
            sCmd.Transaction = tx;
            sCmd.CommandText = "UPDATE SettlementSagas SET Status = @st, LastError = NULL, UpdatedAtUtc = @up WHERE SagaId = @id;";
            sCmd.Parameters.AddWithValue("@st", (int)SagaStatus.Completed);
            sCmd.Parameters.AddWithValue("@up", now.ToString("O"));
            sCmd.Parameters.AddWithValue("@id", saga.SagaId);
            sCmd.ExecuteNonQuery();

            tx.Commit();
        }
        finally
        {
            _gate.Release();
        }
    }

    public void CompensateSettlementFailure(string sagaId, string reason)
    {
        _gate.Wait();
        try
        {
            using var conn = Open();
            using var tx = conn.BeginTransaction(IsolationLevel.Serializable);

            SettlementSagaRecord? saga = GetSagaById(conn, tx, sagaId);
            if (saga is null || saga.Status is SagaStatus.Completed or SagaStatus.Compensated)
            {
                return;
            }

            var accounts = LoadAccountsOrdered(conn, tx, [saga.PayerAccountId, "ESCROW-CLEARING"]);
            var payer = accounts[saga.PayerAccountId];
            var escrow = accounts["ESCROW-CLEARING"];
            DateTime now = DateTime.UtcNow;

            UpdateAccountWithCas(conn, tx, escrow.AccountId, checked(escrow.BalanceKurus - saga.AmountKurus), escrow.HeldKurus, escrow.Version, now);
            UpdateAccountWithCas(conn, tx, payer.AccountId, checked(payer.BalanceKurus + saga.AmountKurus), Math.Max(0, payer.HeldKurus - saga.AmountKurus), payer.Version, now);

            InsertBalancedJournal(conn, tx, $"JRN-{Guid.NewGuid().ToString("N")[..12].ToUpperInvariant()}", saga.SagaId, "SAGA_COMPENSATION_REFUND", now,
            [
                new PostingLine(escrow.AccountId, 0, saga.AmountKurus, $"Telafi iadesi <- {saga.SagaId}"),
                new PostingLine(payer.AccountId, saga.AmountKurus, 0, $"Müşteri cüzdan iadesi -> {saga.SagaId}")
            ]);

            using var sCmd = conn.CreateCommand();
            sCmd.Transaction = tx;
            sCmd.CommandText = "UPDATE SettlementSagas SET Status = @st, LastError = @err, UpdatedAtUtc = @up WHERE SagaId = @id;";
            sCmd.Parameters.AddWithValue("@st", (int)SagaStatus.Compensated);
            sCmd.Parameters.AddWithValue("@err", reason);
            sCmd.Parameters.AddWithValue("@up", now.ToString("O"));
            sCmd.Parameters.AddWithValue("@id", saga.SagaId);
            sCmd.ExecuteNonQuery();

            tx.Commit();
        }
        finally
        {
            _gate.Release();
        }
    }

    public IReadOnlyList<LedgerAccount> GetAccounts()
    {
        using var conn = Open();
        var list = new List<LedgerAccount>();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT AccountId, OwnerName, Kind, BalanceKurus, HeldKurus, Version, AllowNegative, UpdatedAtUtc FROM LedgerAccounts ORDER BY AccountId;";
        using var r = cmd.ExecuteReader();
        while (r.Read()) list.Add(ReadAccount(r));
        return list;
    }

    public IReadOnlyList<SettlementSagaRecord> GetSagas(int limit = 50)
    {
        using var conn = Open();
        var list = new List<SettlementSagaRecord>();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT SagaId, IdempotencyKey, PayerAccountId, MerchantAccountId, AmountKurus, FeeKurus, Status, RetryCount, LastError, CreatedAtUtc, UpdatedAtUtc FROM SettlementSagas ORDER BY CreatedAtUtc DESC LIMIT @lim;";
        cmd.Parameters.AddWithValue("@lim", Math.Clamp(limit, 1, 500));
        using var r = cmd.ExecuteReader();
        while (r.Read()) list.Add(ReadSaga(r));
        return list;
    }

    public IReadOnlyList<OutboxMessageRecord> GetOutboxMessages(int limit = 50)
    {
        using var conn = Open();
        var list = new List<OutboxMessageRecord>();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT SequenceId, MessageId, EventType, AggregateId, PayloadJson, Status, AttemptCount, NextAttemptAtUtc, CreatedAtUtc, PublishedAtUtc, LastError FROM OutboxMessages ORDER BY SequenceId DESC LIMIT @lim;";
        cmd.Parameters.AddWithValue("@lim", Math.Clamp(limit, 1, 500));
        using var r = cmd.ExecuteReader();
        while (r.Read()) list.Add(ReadOutbox(r));
        return list;
    }

    public IReadOnlyList<DeadLetterMessageRecord> GetDeadLetters(int limit = 50) =>
        GetOutboxMessages(500)
            .Where(o => o.Status == OutboxStatus.DeadLetter)
            .Take(limit)
            .Select(o => new DeadLetterMessageRecord(o.SequenceId, o.MessageId, o.EventType, o.AggregateId, o.PayloadJson, o.AttemptCount, o.LastError ?? "Unknown", o.NextAttemptAtUtc))
            .ToList();

    public IReadOnlyList<JournalEntryRecord> GetJournalEntries(int limit = 50)
    {
        using var conn = Open();
        var entries = new List<JournalEntryRecord>();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT EntryId, CorrelationId, EntryType, CreatedAtUtc FROM JournalEntries ORDER BY CreatedAtUtc DESC LIMIT @lim;";
        cmd.Parameters.AddWithValue("@lim", Math.Clamp(limit, 1, 200));
        using var r = cmd.ExecuteReader();
        while (r.Read())
        {
            entries.Add(new JournalEntryRecord(r.GetString(0), r.GetString(1), r.GetString(2), DateTime.Parse(r.GetString(3), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind), []));
        }

        for (int i = 0; i < entries.Count; i++)
        {
            var e = entries[i];
            var lines = new List<PostingLine>();
            using var lCmd = conn.CreateCommand();
            lCmd.CommandText = "SELECT AccountId, DebitKurus, CreditKurus, Memo FROM JournalPostings WHERE EntryId = @id ORDER BY Id;";
            lCmd.Parameters.AddWithValue("@id", e.EntryId);
            using var lr = lCmd.ExecuteReader();
            while (lr.Read()) lines.Add(new PostingLine(lr.GetString(0), lr.GetInt64(1), lr.GetInt64(2), lr.GetString(3)));
            entries[i] = e with { Lines = lines };
        }
        return entries;
    }

    public LedgerSummary GetSummary(string rateLimiterProvider, string eventBusProvider)
    {
        using var conn = Open();
        long sumBal = ScalarLong(conn, "SELECT COALESCE(SUM(BalanceKurus), 0) FROM LedgerAccounts;");
        long sumHeld = ScalarLong(conn, "SELECT COALESCE(SUM(HeldKurus), 0) FROM LedgerAccounts;");
        int acctCnt = (int)ScalarLong(conn, "SELECT COUNT(1) FROM LedgerAccounts;");
        long compOk = ScalarLong(conn, "SELECT COUNT(1) FROM SettlementSagas WHERE Status = 1;");
        long compRev = ScalarLong(conn, "SELECT COUNT(1) FROM SettlementSagas WHERE Status = 3;");
        long pending = ScalarLong(conn, "SELECT COUNT(1) FROM OutboxMessages WHERE Status = 0;");
        long pub = ScalarLong(conn, "SELECT COUNT(1) FROM OutboxMessages WHERE Status = 1;");
        long dlq = ScalarLong(conn, "SELECT COUNT(1) FROM OutboxMessages WHERE Status = 2;");
        long jrn = ScalarLong(conn, "SELECT COUNT(1) FROM JournalEntries;");
        long diffPostings = ScalarLong(conn, "SELECT COALESCE(SUM(DebitKurus) - SUM(CreditKurus), 0) FROM JournalPostings;");

        return new LedgerSummary(
            ProviderName, rateLimiterProvider, eventBusProvider,
            sumBal, sumHeld, acctCnt, compOk, compRev,
            pending, pub, dlq, jrn,
            ConservationInvariantHolds: sumBal == 0 && diffPostings == 0);
    }

    private static long ScalarLong(SqliteConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
    }

    private static void SeedAccount(SqliteConnection conn, SqliteTransaction tx, string id, string owner, AccountKind kind, long bal, bool allowNegative, DateTime now)
    {
        using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "INSERT INTO LedgerAccounts (AccountId, OwnerName, Kind, BalanceKurus, HeldKurus, Version, AllowNegative, UpdatedAtUtc) VALUES (@id, @ow, @k, @bal, 0, 1, @neg, @dt);";
        cmd.Parameters.AddWithValue("@id", id);
        cmd.Parameters.AddWithValue("@ow", owner);
        cmd.Parameters.AddWithValue("@k", (int)kind);
        cmd.Parameters.AddWithValue("@bal", bal);
        cmd.Parameters.AddWithValue("@neg", allowNegative ? 1 : 0);
        cmd.Parameters.AddWithValue("@dt", now.ToString("O"));
        cmd.ExecuteNonQuery();
    }

    private static Dictionary<string, LedgerAccount> LoadAccountsOrdered(SqliteConnection conn, SqliteTransaction tx, IEnumerable<string> ids)
    {
        var ordered = ids.Distinct(StringComparer.Ordinal).OrderBy(x => x, StringComparer.Ordinal).ToArray();
        var map = new Dictionary<string, LedgerAccount>(StringComparer.Ordinal);
        foreach (string id in ordered)
        {
            using var cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = "SELECT AccountId, OwnerName, Kind, BalanceKurus, HeldKurus, Version, AllowNegative, UpdatedAtUtc FROM LedgerAccounts WHERE AccountId = @id;";
            cmd.Parameters.AddWithValue("@id", id);
            using var r = cmd.ExecuteReader();
            if (r.Read()) map[id] = ReadAccount(r);
        }
        return map;
    }

    private static void UpdateAccountWithCas(SqliteConnection conn, SqliteTransaction tx, string id, long newBal, long newHeld, long expectedVersion, DateTime now)
    {
        using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "UPDATE LedgerAccounts SET BalanceKurus = @b, HeldKurus = @h, Version = Version + 1, UpdatedAtUtc = @dt WHERE AccountId = @id AND Version = @v;";
        cmd.Parameters.AddWithValue("@b", newBal);
        cmd.Parameters.AddWithValue("@h", newHeld);
        cmd.Parameters.AddWithValue("@dt", now.ToString("O"));
        cmd.Parameters.AddWithValue("@id", id);
        cmd.Parameters.AddWithValue("@v", expectedVersion);
        if (cmd.ExecuteNonQuery() != 1)
        {
            throw new LedgerDomainException($"Optimistic concurrency çakışması: {id}", 409, "CONCURRENCY_CONFLICT");
        }
    }

    private static void InsertBalancedJournal(SqliteConnection conn, SqliteTransaction tx, string entryId, string corrId, string entryType, DateTime now, IReadOnlyList<PostingLine> lines)
    {
        long dr = lines.Sum(l => l.DebitKurus);
        long cr = lines.Sum(l => l.CreditKurus);
        if (dr != cr || dr <= 0 || lines.Any(l => l.DebitKurus < 0 || l.CreditKurus < 0))
            throw new LedgerDomainException("Çift taraflı muhasebe denklik ihlali.", 500, "UNBALANCED_JOURNAL");

        using (var j = conn.CreateCommand())
        {
            j.Transaction = tx;
            j.CommandText = "INSERT INTO JournalEntries (EntryId, CorrelationId, EntryType, CreatedAtUtc) VALUES (@id, @c, @t, @dt);";
            j.Parameters.AddWithValue("@id", entryId);
            j.Parameters.AddWithValue("@c", corrId);
            j.Parameters.AddWithValue("@t", entryType);
            j.Parameters.AddWithValue("@dt", now.ToString("O"));
            j.ExecuteNonQuery();
        }

        foreach (var l in lines)
        {
            using var p = conn.CreateCommand();
            p.Transaction = tx;
            p.CommandText = "INSERT INTO JournalPostings (EntryId, AccountId, DebitKurus, CreditKurus, Memo) VALUES (@eid, @aid, @dr, @cr, @m);";
            p.Parameters.AddWithValue("@eid", entryId);
            p.Parameters.AddWithValue("@aid", l.AccountId);
            p.Parameters.AddWithValue("@dr", l.DebitKurus);
            p.Parameters.AddWithValue("@cr", l.CreditKurus);
            p.Parameters.AddWithValue("@m", l.Memo);
            p.ExecuteNonQuery();
        }
    }

    private static SettlementSagaRecord? GetSagaById(SqliteConnection conn, SqliteTransaction tx, string sagaId)
    {
        using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = "SELECT SagaId, IdempotencyKey, PayerAccountId, MerchantAccountId, AmountKurus, FeeKurus, Status, RetryCount, LastError, CreatedAtUtc, UpdatedAtUtc FROM SettlementSagas WHERE SagaId = @id;";
        cmd.Parameters.AddWithValue("@id", sagaId);
        using var r = cmd.ExecuteReader();
        return r.Read() ? ReadSaga(r) : null;
    }

    private static LedgerAccount ReadAccount(SqliteDataReader r) => new(
        r.GetString(0), r.GetString(1), (AccountKind)r.GetInt32(2), r.GetInt64(3), r.GetInt64(4), r.GetInt64(5),
        r.GetInt32(6) != 0, DateTime.Parse(r.GetString(7), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));

    private static SettlementSagaRecord ReadSaga(SqliteDataReader r) => new(
        r.GetString(0), r.GetString(1), r.GetString(2), r.GetString(3), r.GetInt64(4), r.GetInt64(5),
        (SagaStatus)r.GetInt32(6), r.GetInt32(7), r.IsDBNull(8) ? null : r.GetString(8),
        DateTime.Parse(r.GetString(9), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
        DateTime.Parse(r.GetString(10), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));

    private static OutboxMessageRecord ReadOutbox(SqliteDataReader r) => new(
        r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3), r.GetString(4),
        (OutboxStatus)r.GetInt32(5), r.GetInt32(6),
        DateTime.Parse(r.GetString(7), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
        DateTime.Parse(r.GetString(8), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
        r.IsDBNull(9) ? null : DateTime.Parse(r.GetString(9), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
        r.IsDBNull(10) ? null : r.GetString(10));

    private SqliteConnection Open()
    {
        var c = new SqliteConnection(_connectionString);
        c.Open();
        return c;
    }
}
