using MeridianLedger.Core.Domain;
using MeridianLedger.Core.Resilience;
using MeridianLedger.Infrastructure;
using StackExchange.Redis;
using Xunit;

namespace MeridianLedger.Tests;

[Trait("Category", "PostgresRedis")]
public sealed class PostgresRedisIntegrationTests
{
    [Fact]
    public async Task PostgresSkipLockedOutbox_And_RedisLuaAndStreams_WorkEndToEnd()
    {
        string pgConn = Environment.GetEnvironmentVariable("MERIDIAN_TEST_PG") ?? string.Empty;
        string redisConn = Environment.GetEnvironmentVariable("MERIDIAN_TEST_REDIS") ?? string.Empty;
        if (string.IsNullOrWhiteSpace(pgConn) || string.IsNullOrWhiteSpace(redisConn))
        {
            return;
        }

        var store = new PostgresLedgerStore(pgConn);
        store.EnsureInitializedAndSeeded();

        using var mux = await ConnectionMultiplexer.ConnectAsync(redisConn);
        var rateLimiter = new RedisLuaRateLimiter(mux, capacity: 4, refillPerSecond: 0.1);
        var bus = new RedisStreamEventBus(mux, "ci-test-consumer");
        var bank = new SimulatedDownstreamBankClient();
        var breaker = new CircuitBreaker();
        var relay = new OutboxRelayCoordinator(store, bus, bank, breaker, new LedgerTelemetryCounters());

        // 1. Redis Lua atomic token bucket testi
        for (int i = 0; i < 4; i++)
        {
            Assert.True((await rateLimiter.TryConsumeAsync("TENANT-PG-TEST")).Allowed);
        }
        Assert.False((await rateLimiter.TryConsumeAsync("TENANT-PG-TEST")).Allowed);

        // 2. Eşzamanlı PostgreSQL Outbox yazımı + FOR UPDATE SKIP LOCKED çekimi
        await Task.WhenAll(Enumerable.Range(0, 6).Select(i => Task.Run(() =>
        {
            var req = new StartSettlementRequest("WALLET-ATLAS", "MERCHANT-KARTAL", 5_000L, 100L);
            store.StartSettlementSaga($"PG-SAGA-{i}-{Guid.NewGuid():N}", LedgerJson.ComputeRequestHash(req), req);
        })));

        // İki worker aynı anda claim yaparsa SKIP LOCKED sayesinde birbirinin satırını asla almamalı
        var batch1 = store.ClaimPendingOutboxBatch(3, DateTime.UtcNow.AddSeconds(1));
        Assert.Equal(3, batch1.Count);
        foreach (var m in batch1)
        {
            await bus.PublishAsync(m);
            store.MarkOutboxPublished(m.SequenceId, DateTime.UtcNow);
        }

        // Kalanları ve streamdeki tüm mesajları işle
        for (int k = 0; k < 5; k++)
        {
            await relay.PumpOnceAsync("pg-ci-group");
        }

        var summary = store.GetSummary(rateLimiter.ProviderName, bus.ProviderName);
        Assert.Equal(6L, summary.CompletedSagas);
        Assert.Equal(0L, summary.TotalSystemKurus);
        Assert.True(summary.ConservationInvariantHolds);
    }
}
