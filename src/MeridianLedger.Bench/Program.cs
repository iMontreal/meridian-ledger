using System.Diagnostics;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using MeridianLedger.Core.Domain;
using MeridianLedger.Core.Resilience;
using MeridianLedger.Infrastructure;

string baseUrl = args.Length > 0 ? args[0].TrimEnd('/') : "http://127.0.0.1:5155";
int totalRequests = args.Length > 1 && int.TryParse(args[1], out int n) ? n : 400;
int concurrency = args.Length > 2 && int.TryParse(args[2], out int c) ? c : 16;

using var http = new HttpClient { BaseAddress = new Uri(baseUrl), Timeout = TimeSpan.FromSeconds(15) };
var login = await http.PostAsJsonAsync("/api/auth/login", new { Username = "admin", Password = "MeridianLedger!2026" });
login.EnsureSuccessStatusCode();
string token = JsonDocument.Parse(await login.Content.ReadAsStringAsync()).RootElement.GetProperty("Token").GetString()!;
http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);

var ring = new LatencyRingBuffer(totalRequests + 64);
int accepted = 0, failed = 0;
string[] payers = ["WALLET-ATLAS", "WALLET-MARMARA", "WALLET-EGE"];
string[] merchants = ["MERCHANT-KARTAL", "MERCHANT-TEKNOPARK"];

var sw = Stopwatch.StartNew();
await Parallel.ForEachAsync(Enumerable.Range(0, totalRequests), new ParallelOptions { MaxDegreeOfParallelism = concurrency }, async (i, ct) =>
{
    long t0 = Stopwatch.GetTimestamp();
    try
    {
        using var req = new HttpRequestMessage(HttpMethod.Post, "/api/settlements");
        req.Headers.Add("Idempotency-Key", $"BENCH-{i}-{Guid.NewGuid():N}");
        req.Headers.Add("X-Bypass-RateLimit", "1");
        req.Content = JsonContent.Create(new StartSettlementRequest(
            payers[i % payers.Length],
            merchants[i % merchants.Length],
            12_00,
            25));
        using var resp = await http.SendAsync(req, ct);
        if (resp.IsSuccessStatusCode) Interlocked.Increment(ref accepted);
        else Interlocked.Increment(ref failed);
    }
    catch
    {
        Interlocked.Increment(ref failed);
    }
    finally
    {
        ring.Record(Stopwatch.GetElapsedTime(t0).TotalMilliseconds);
    }
});
sw.Stop();

// Outbox işlemlerinin bitmesi için kısa süre bekle ve muhasebe denkliğini doğrula
JsonDocument? finalTel = null;
for (int w = 0; w < 30; w++)
{
    finalTel = JsonDocument.Parse(await http.GetStringAsync("/api/telemetry"));
    long pend = finalTel.RootElement.GetProperty("Telemetry").GetProperty("Summary").GetProperty("PendingOutboxCount").GetInt64();
    if (pend == 0) break;
    await Task.Delay(120);
}

var summary = finalTel!.RootElement.GetProperty("Telemetry").GetProperty("Summary");
var (p50, p95, p99, max) = ring.GetPercentiles();
double rps = totalRequests / Math.Max(0.001, sw.Elapsed.TotalSeconds);

Console.WriteLine($"MeridianLedger Load Benchmark @ {baseUrl}");
Console.WriteLine($"  Requests : {totalRequests} (Concurrency={concurrency}) | Accepted={accepted} | Failed={failed}");
Console.WriteLine($"  Throughput: {rps:N1} req/sec | Total Elapsed={sw.Elapsed.TotalMilliseconds:N1} ms");
Console.WriteLine($"  Latency  : p50={p50} ms | p95={p95} ms | p99={p99} ms | max={max} ms");
Console.WriteLine($"  Invariants: CompletedSagas={summary.GetProperty("CompletedSagas").GetInt64()} | TotalSystemKurus={summary.GetProperty("TotalSystemKurus").GetInt64()} | Conserved={summary.GetProperty("ConservationInvariantHolds").GetBoolean()}");
