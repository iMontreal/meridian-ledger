using MeridianLedger.Core.Abstractions;
using MeridianLedger.Core.Resilience;
using MeridianLedger.Infrastructure;
using StackExchange.Redis;

string? pgConn = Environment.GetEnvironmentVariable("MERIDIAN_PG_CONN");
string? redisConn = Environment.GetEnvironmentVariable("MERIDIAN_REDIS_CONN");
string? sqlitePath = Environment.GetEnvironmentVariable("MERIDIAN_LEDGER_DB") ?? SqliteLedgerStore.DefaultDatabasePath;

ILedgerStore store = !string.IsNullOrWhiteSpace(pgConn)
    ? new PostgresLedgerStore(pgConn)
    : new SqliteLedgerStore(sqlitePath);
store.EnsureInitializedAndSeeded();

using IConnectionMultiplexer? redisMux = !string.IsNullOrWhiteSpace(redisConn)
    ? ConnectionMultiplexer.Connect(redisConn)
    : null;

IEventBus bus = redisMux is not null
    ? new RedisStreamEventBus(redisMux, $"relay-{Environment.MachineName}-{Environment.ProcessId}")
    : new InProcessEventBus();

var coordinator = new OutboxRelayCoordinator(
    store,
    bus,
    new SimulatedDownstreamBankClient(),
    new CircuitBreaker(),
    new LedgerTelemetryCounters());

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
Console.WriteLine($"MeridianLedger.Relay started. Storage={store.ProviderName}, Bus={bus.ProviderName}");

while (!cts.IsCancellationRequested)
{
    try
    {
        var (pub, proc) = await coordinator.PumpOnceAsync(ct: cts.Token);
        if (pub > 0 || proc > 0)
        {
            Console.WriteLine($"[{DateTime.UtcNow:HH:mm:ss}] Relay published={pub}, consumer processed={proc}");
        }
        else
        {
            await Task.Delay(150, cts.Token);
        }
    }
    catch (OperationCanceledException) when (cts.IsCancellationRequested)
    {
        break;
    }
}
