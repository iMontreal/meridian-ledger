namespace MeridianLedger.Core.Domain;

public enum AccountKind
{
    Asset = 0,
    Liability = 1,
    Escrow = 2,
    Revenue = 3
}

public enum SagaStatus
{
    FundsReserved = 0,
    Completed = 1,
    Compensating = 2,
    Compensated = 3,
    DeadLettered = 4
}

public enum OutboxStatus
{
    Pending = 0,
    Published = 1,
    DeadLetter = 2
}

public enum DownstreamSettlementMode
{
    Healthy = 0,
    AlwaysFail = 1,
    Flaky50Percent = 2,
    SlowLatency = 3
}

public enum CircuitState
{
    Closed = 0,
    Open = 1,
    HalfOpen = 2
}

public sealed record LedgerAccount(
    string AccountId,
    string OwnerName,
    AccountKind Kind,
    long BalanceKurus,
    long HeldKurus,
    long Version,
    bool AllowNegative,
    DateTime UpdatedAtUtc);

public sealed record PostingLine(
    string AccountId,
    long DebitKurus,
    long CreditKurus,
    string Memo);

public sealed record JournalEntryRecord(
    string EntryId,
    string CorrelationId,
    string EntryType,
    DateTime CreatedAtUtc,
    IReadOnlyList<PostingLine> Lines);

public sealed record SettlementSagaRecord(
    string SagaId,
    string IdempotencyKey,
    string PayerAccountId,
    string MerchantAccountId,
    long AmountKurus,
    long FeeKurus,
    SagaStatus Status,
    int RetryCount,
    string? LastError,
    DateTime CreatedAtUtc,
    DateTime UpdatedAtUtc);

public sealed record OutboxMessageRecord(
    long SequenceId,
    string MessageId,
    string EventType,
    string AggregateId,
    string PayloadJson,
    OutboxStatus Status,
    int AttemptCount,
    DateTime NextAttemptAtUtc,
    DateTime CreatedAtUtc,
    DateTime? PublishedAtUtc,
    string? LastError);

public sealed record DeadLetterMessageRecord(
    long SequenceId,
    string MessageId,
    string EventType,
    string AggregateId,
    string PayloadJson,
    int AttemptCount,
    string LastError,
    DateTime FailedAtUtc);

public sealed record SettlementRequestedEvent(
    string MessageId,
    string SagaId,
    string PayerAccountId,
    string MerchantAccountId,
    long AmountKurus,
    long FeeKurus);

public sealed record StartSettlementRequest(
    string PayerAccountId,
    string MerchantAccountId,
    long AmountKurus,
    long FeeKurus = 0);

public sealed record StartSettlementResult(
    SettlementSagaRecord Saga,
    bool ReplayedFromIdempotency,
    int HttpStatusCode);

public sealed record RateLimitDecision(
    bool Allowed,
    int RemainingTokens,
    int Capacity,
    int RetryAfterMs,
    string Backend);

public sealed record LedgerSummary(
    string StorageProvider,
    string RateLimiterProvider,
    string EventBusProvider,
    long TotalSystemKurus,
    long TotalHeldKurus,
    int AccountCount,
    long CompletedSagas,
    long CompensatedSagas,
    long PendingOutboxCount,
    long PublishedOutboxCount,
    long DeadLetterCount,
    long TotalJournalEntries,
    bool ConservationInvariantHolds);

public sealed record TelemetrySnapshot(
    LedgerSummary Summary,
    CircuitState CircuitState,
    DownstreamSettlementMode DownstreamMode,
    long RequestsAccepted,
    long RequestsRateLimited,
    long IdempotentReplays,
    long WorkerProcessed,
    long WorkerRetries,
    long CompensationsExecuted,
    double P50LatencyMs,
    double P95LatencyMs,
    double P99LatencyMs,
    double MaxLatencyMs);

public sealed class LedgerDomainException(string message, int statusCode = 400, string code = "DOMAIN_ERROR")
    : Exception(message)
{
    public int StatusCode { get; } = statusCode;
    public string Code { get; } = code;
}
