using MeridianLedger.Core.Domain;

namespace MeridianLedger.Core.Abstractions;

public interface ILedgerStore
{
    string ProviderName { get; }
    void EnsureInitializedAndSeeded();

    StartSettlementResult StartSettlementSaga(
        string idempotencyKey,
        string requestHash,
        StartSettlementRequest request);

    IReadOnlyList<OutboxMessageRecord> ClaimPendingOutboxBatch(int maxCount, DateTime nowUtc);
    void MarkOutboxPublished(long sequenceId, DateTime publishedAtUtc);
    void ScheduleOutboxRetryOrDeadLetter(long sequenceId, string error, DateTime nowUtc, int maxAttempts = 4);
    int ReplayDeadLetter(long? sequenceId = null);

    bool TryBeginInboxProcessing(string messageId, string consumerName);
    void CompleteSettlementSuccess(string sagaId, string messageId, string consumerName);
    void CompensateSettlementFailure(string sagaId, string reason);

    IReadOnlyList<LedgerAccount> GetAccounts();
    IReadOnlyList<SettlementSagaRecord> GetSagas(int limit = 50);
    IReadOnlyList<OutboxMessageRecord> GetOutboxMessages(int limit = 50);
    IReadOnlyList<DeadLetterMessageRecord> GetDeadLetters(int limit = 50);
    IReadOnlyList<JournalEntryRecord> GetJournalEntries(int limit = 50);
    LedgerSummary GetSummary(string rateLimiterProvider, string eventBusProvider);
}

public interface IRateLimiter
{
    string ProviderName { get; }
    Task<RateLimitDecision> TryConsumeAsync(string tenantKey, int tokens = 1, CancellationToken ct = default);
}

public interface IEventBus
{
    string ProviderName { get; }
    Task PublishAsync(OutboxMessageRecord message, CancellationToken ct = default);
    Task<IReadOnlyList<BusEnvelope>> ConsumeAsync(string consumerGroup, int maxCount, CancellationToken ct = default);
    Task AckAsync(string consumerGroup, string receiptId, CancellationToken ct = default);
}

public sealed record BusEnvelope(
    string ReceiptId,
    string MessageId,
    string EventType,
    string PayloadJson);

public interface IDownstreamBankClient
{
    DownstreamSettlementMode Mode { get; set; }
    Task<(bool Accepted, string Message)> AuthorizeSettlementAsync(SettlementRequestedEvent evt, CancellationToken ct = default);
}
