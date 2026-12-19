using System.Text.Json;
using MeridianLedger.Core.Abstractions;
using MeridianLedger.Core.Domain;
using MeridianLedger.Core.Resilience;

namespace MeridianLedger.Infrastructure;

public sealed class OutboxRelayCoordinator
{
    private readonly ILedgerStore _store;
    private readonly IEventBus _bus;
    private readonly IDownstreamBankClient _bank;
    private readonly CircuitBreaker _breaker;
    private readonly LedgerTelemetryCounters _counters;

    public OutboxRelayCoordinator(
        ILedgerStore store,
        IEventBus bus,
        IDownstreamBankClient bank,
        CircuitBreaker breaker,
        LedgerTelemetryCounters counters)
    {
        _store = store;
        _bus = bus;
        _bank = bank;
        _breaker = breaker;
        _counters = counters;
    }

    public async Task<(int RelayPublished, int ConsumerProcessed)> PumpOnceAsync(string consumerGroup = "settlement-workers", int batchSize = 32, CancellationToken ct = default, DateTime? utcNowOverride = null)
    {
        DateTime now = utcNowOverride ?? DateTime.UtcNow;
        int published = 0;
        var outboxBatch = _store.ClaimPendingOutboxBatch(batchSize, now);
        foreach (var msg in outboxBatch)
        {
            if (!_breaker.AllowAttempt())
            {
                _counters.IncWorkerRetries();
                _store.ScheduleOutboxRetryOrDeadLetter(msg.SequenceId, "CIRCUIT_OPEN: Downstream banka devre kesicisi açık.", now);
                continue;
            }

            try
            {
                await _bus.PublishAsync(msg, ct);
                _store.MarkOutboxPublished(msg.SequenceId, now);
                published++;
            }
            catch (Exception ex)
            {
                _breaker.RecordFailure();
                _counters.IncWorkerRetries();
                _store.ScheduleOutboxRetryOrDeadLetter(msg.SequenceId, ex.Message, now);
            }
        }

        int processed = 0;
        var envelopes = await _bus.ConsumeAsync(consumerGroup, batchSize, ct);
        foreach (var env in envelopes)
        {
            var evt = JsonSerializer.Deserialize<SettlementRequestedEvent>(env.PayloadJson, LedgerJson.Options);
            if (evt is null)
            {
                await _bus.AckAsync(consumerGroup, env.ReceiptId, ct);
                continue;
            }

            // İdempotent Inbox dedup: aynı mesaj başka bir tüketici veya replay ile tekrar gelirse çift bakiye işlemez
            if (!_store.TryBeginInboxProcessing(env.MessageId, consumerGroup))
            {
                await _bus.AckAsync(consumerGroup, env.ReceiptId, ct);
                continue;
            }

            try
            {
                if (!_breaker.AllowAttempt())
                {
                    throw new InvalidOperationException("CIRCUIT_OPEN: Devre kesici açık olduğu için telafi akışı tetiklendi.");
                }

                var (accepted, bankMsg) = await _bank.AuthorizeSettlementAsync(evt, ct);
                if (accepted)
                {
                    _breaker.RecordSuccess();
                    _store.CompleteSettlementSuccess(evt.SagaId, env.MessageId, consumerGroup);
                    _counters.IncWorkerProcessed();
                }
                else
                {
                    _breaker.RecordFailure();
                    _store.CompensateSettlementFailure(evt.SagaId, bankMsg);
                    _counters.IncCompensations();
                }
            }
            catch (Exception ex)
            {
                _breaker.RecordFailure();
                _store.CompensateSettlementFailure(evt.SagaId, ex.Message);
                _counters.IncCompensations();
            }

            await _bus.AckAsync(consumerGroup, env.ReceiptId, ct);
            processed++;
        }

        return (published, processed);
    }
}
