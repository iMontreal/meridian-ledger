using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using MeridianLedger.Api;
using MeridianLedger.Core.Abstractions;
using MeridianLedger.Core.Domain;
using MeridianLedger.Core.Resilience;
using MeridianLedger.Infrastructure;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace MeridianLedger.Tests;

public sealed class DistributedLedgerTests : IDisposable
{
    private readonly string _tempDir;
    private readonly string _dbPath;

    public DistributedLedgerTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"meridian_ledger_test_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "ledger-test.db");
    }

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        if (Directory.Exists(_tempDir))
        {
            Directory.Delete(_tempDir, recursive: true);
        }
    }

    private SqliteLedgerStore CreateStore()
    {
        var s = new SqliteLedgerStore(_dbPath);
        s.EnsureInitializedAndSeeded();
        return s;
    }

    [Fact]
    public async Task LedgerOutbox_AtomicReserveAndRelay_PreservesZeroSumInvariant()
    {
        var store = CreateStore();
        var bus = new InProcessEventBus();
        var bank = new SimulatedDownstreamBankClient();
        var breaker = new CircuitBreaker();
        var counters = new LedgerTelemetryCounters();
        var relay = new OutboxRelayCoordinator(store, bus, bank, breaker, counters);

        var req = new StartSettlementRequest("WALLET-ATLAS", "MERCHANT-KARTAL", 250_00, 5_00);
        var start = store.StartSettlementSaga("KEY-ATOMIC-1", LedgerJson.ComputeRequestHash(req), req);
        Assert.False(start.ReplayedFromIdempotency);
        Assert.Equal(SagaStatus.FundsReserved, start.Saga.Status);

        var midSummary = store.GetSummary("InMem", bus.ProviderName);
        Assert.Equal(0L, midSummary.TotalSystemKurus);
        Assert.Equal(250_00L, midSummary.TotalHeldKurus);
        Assert.True(midSummary.ConservationInvariantHolds);

        var (pub, proc) = await relay.PumpOnceAsync();
        Assert.Equal(1, pub);
        Assert.Equal(1, proc);

        var doneSummary = store.GetSummary("InMem", bus.ProviderName);
        Assert.Equal(0L, doneSummary.TotalHeldKurus);
        Assert.Equal(1L, doneSummary.CompletedSagas);
        Assert.True(doneSummary.ConservationInvariantHolds);

        var accounts = store.GetAccounts().ToDictionary(a => a.AccountId);
        Assert.Equal(245_00L, accounts["MERCHANT-KARTAL"].BalanceKurus);
        Assert.Equal(5_00L, accounts["PLATFORM-FEE"].BalanceKurus);
    }

    [Fact]
    public void IdempotencyKey_ReplaysExactPayload_AndRejectsConflictingPayload()
    {
        var store = CreateStore();
        var req1 = new StartSettlementRequest("WALLET-ATLAS", "MERCHANT-KARTAL", 100_00, 2_00);
        var first = store.StartSettlementSaga("IDEM-SAME-1", LedgerJson.ComputeRequestHash(req1), req1);
        var second = store.StartSettlementSaga("IDEM-SAME-1", LedgerJson.ComputeRequestHash(req1), req1);

        Assert.False(first.ReplayedFromIdempotency);
        Assert.True(second.ReplayedFromIdempotency);
        Assert.Equal(first.Saga.SagaId, second.Saga.SagaId);

        var conflictReq = req1 with { AmountKurus = 999_00 };
        var ex = Assert.Throws<LedgerDomainException>(() =>
            store.StartSettlementSaga("IDEM-SAME-1", LedgerJson.ComputeRequestHash(conflictReq), conflictReq));
        Assert.Equal(409, ex.StatusCode);
        Assert.Equal("IDEMPOTENCY_CONFLICT", ex.Code);
    }

    [Fact]
    public async Task ConcurrentRace_NeverAllowsNegativeBalanceOrDoubleSpend()
    {
        var store = CreateStore();
        // WALLET-EGE başlangıç bakiyesi 2_000_000_00 kuruş (2M TL). Her biri 500_000_00 kuruşluk 10 eşzamanlı transfer atıyoruz: sadece 4'ü geçmeli!
        int succeeded = 0;
        var tasks = Enumerable.Range(0, 10).Select(i => Task.Run(() =>
        {
            var req = new StartSettlementRequest("WALLET-EGE", "MERCHANT-TEKNOPARK", 500_000_00L, 1_000_00L);
            try
            {
                store.StartSettlementSaga($"RACE-{i}", LedgerJson.ComputeRequestHash(req), req);
                Interlocked.Increment(ref succeeded);
            }
            catch (LedgerDomainException ex) when (ex.Code == "INSUFFICIENT_FUNDS")
            {
            }
        }));

        await Task.WhenAll(tasks);
        Assert.Equal(4, succeeded);

        var ege = store.GetAccounts().Single(a => a.AccountId == "WALLET-EGE");
        Assert.Equal(0L, ege.BalanceKurus);
        Assert.Equal(2_000_000_00L, ege.HeldKurus);
        Assert.True(store.GetSummary("InMem", "InMem").ConservationInvariantHolds);
    }

    [Fact]
    public async Task InboxDeduplication_PreventsDoubleCreditOnDuplicateEventDelivery()
    {
        var store = CreateStore();
        var bus = new InProcessEventBus();
        var bank = new SimulatedDownstreamBankClient();
        var relay = new OutboxRelayCoordinator(store, bus, bank, new CircuitBreaker(), new LedgerTelemetryCounters());

        var req = new StartSettlementRequest("WALLET-MARMARA", "MERCHANT-KARTAL", 50_000L, 1_000L);
        store.StartSettlementSaga("DEDUP-KEY-1", LedgerJson.ComputeRequestHash(req), req);

        var msg = store.ClaimPendingOutboxBatch(10, DateTime.UtcNow).Single();
        await bus.PublishAsync(msg);
        await bus.PublishAsync(msg); // Kasıtlı çift teslimat!

        var (_, processed) = await relay.PumpOnceAsync();
        Assert.Equal(1, processed);

        var merchant = store.GetAccounts().Single(a => a.AccountId == "MERCHANT-KARTAL");
        Assert.Equal(49_000L, merchant.BalanceKurus);
        Assert.Equal(1L, store.GetSummary("InMem", bus.ProviderName).CompletedSagas);
    }

    [Fact]
    public async Task DownstreamOutage_CompensatesEarlySagas_OpensCircuit_DeadLettersAndReplaysCleanly()
    {
        var store = CreateStore();
        var bus = new InProcessEventBus();
        var bank = new SimulatedDownstreamBankClient { Mode = DownstreamSettlementMode.AlwaysFail };
        var breaker = new CircuitBreaker(failureThreshold: 2, openDuration: TimeSpan.FromSeconds(30));
        var relay = new OutboxRelayCoordinator(store, bus, bank, breaker, new LedgerTelemetryCounters());

        // 2 saga banka reddiyle devreyi açar ve otomatik telafi (refund) yapar
        for (int i = 0; i < 2; i++)
        {
            var req = new StartSettlementRequest("WALLET-ATLAS", "MERCHANT-KARTAL", 10_000L, 200L);
            store.StartSettlementSaga($"FAIL-{i}", LedgerJson.ComputeRequestHash(req), req);
            await relay.PumpOnceAsync();
        }

        Assert.Equal(CircuitState.Open, breaker.CurrentState);
        Assert.Equal(2L, store.GetSummary("InMem", bus.ProviderName).CompensatedSagas);

        // Devre açıkken gelen yeni işlem outbox retry -> DeadLetter'a gider
        var queuedReq = new StartSettlementRequest("WALLET-ATLAS", "MERCHANT-KARTAL", 30_000L, 500L);
        var queued = store.StartSettlementSaga("DLQ-1", LedgerJson.ComputeRequestHash(queuedReq), queuedReq);

        for (int attempt = 0; attempt < 4; attempt++)
        {
            await relay.PumpOnceAsync(utcNowOverride: DateTime.UtcNow.AddSeconds(attempt * 5 + 1));
        }

        var dlq = store.GetDeadLetters();
        Assert.Single(dlq);
        Assert.Equal(queued.Saga.SagaId, dlq[0].AggregateId);

        // Operatör bankayı iyileştirip devreyi kapatır ve DLQ Replay çalıştırır
        bank.Mode = DownstreamSettlementMode.Healthy;
        breaker.Reset();
        int replayed = store.ReplayDeadLetter();
        Assert.Equal(1, replayed);

        var (pub, proc) = await relay.PumpOnceAsync();
        Assert.Equal(1, pub);
        Assert.Equal(1, proc);

        var summary = store.GetSummary("InMem", bus.ProviderName);
        Assert.Equal(0L, summary.DeadLetterCount);
        Assert.Equal(1L, summary.CompletedSagas);
        Assert.Equal(2L, summary.CompensatedSagas);
        Assert.True(summary.ConservationInvariantHolds);
    }

    [Fact]
    public async Task HttpApi_EnforcesJwtRbac_RateLimiter429_AndExposesPrometheusMetrics()
    {
        var app = MeridianLedgerHost.BuildApp(
            [],
            dbPath: _dbPath,
            listenUrl: "http://127.0.0.1:0",
            enableBackgroundRelay: false,
            rateLimitCapacity: 3,
            rateLimitRefillPerSec: 0.1);
        await app.StartAsync();

        try
        {
            var baseUrl = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
            using var http = new HttpClient { BaseAddress = new Uri(baseUrl) };

            var unauth = await http.PostAsJsonAsync("/api/settlements", new StartSettlementRequest("WALLET-ATLAS", "MERCHANT-KARTAL", 1000, 50));
            Assert.Equal(HttpStatusCode.Unauthorized, unauth.StatusCode);

            // Operator chaos açamamalı (403)
            var opLogin = await http.PostAsJsonAsync("/api/auth/login", new { Username = "operator", Password = "MeridianOp!2026" });
            opLogin.EnsureSuccessStatusCode();
            string opJwt = JsonDocument.Parse(await opLogin.Content.ReadAsStringAsync()).RootElement.GetProperty("Token").GetString()!;

            using (var forbiddenReq = new HttpRequestMessage(HttpMethod.Post, "/api/admin/chaos/mode"))
            {
                forbiddenReq.Headers.Authorization = new AuthenticationHeaderValue("Bearer", opJwt);
                forbiddenReq.Content = JsonContent.Create(new { Mode = "AlwaysFail" });
                Assert.Equal(HttpStatusCode.Forbidden, (await http.SendAsync(forbiddenReq)).StatusCode);
            }

            // Rate limiter kapasitesi 3: ilk 3 istek 202, 4. istek 429 TooManyRequests dönmeli
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", opJwt);
            for (int i = 0; i < 3; i++)
            {
                using var req = new HttpRequestMessage(HttpMethod.Post, "/api/settlements");
                req.Headers.Add("Idempotency-Key", $"API-RL-{i}");
                req.Content = JsonContent.Create(new StartSettlementRequest("WALLET-ATLAS", "MERCHANT-KARTAL", 1000, 50));
                Assert.Equal(HttpStatusCode.Accepted, (await http.SendAsync(req)).StatusCode);
            }

            using var blockedReq = new HttpRequestMessage(HttpMethod.Post, "/api/settlements");
            blockedReq.Headers.Add("Idempotency-Key", "API-RL-BLOCKED");
            blockedReq.Content = JsonContent.Create(new StartSettlementRequest("WALLET-ATLAS", "MERCHANT-KARTAL", 1000, 50));
            Assert.Equal(HttpStatusCode.TooManyRequests, (await http.SendAsync(blockedReq)).StatusCode);

            string metrics = await http.GetStringAsync("/metrics");
            Assert.Contains("meridian_ledger_rate_limited_total 1", metrics);
            Assert.Contains("meridian_ledger_conservation_valid 1", metrics);
        }
        finally
        {
            await app.StopAsync();
        }
    }
}
