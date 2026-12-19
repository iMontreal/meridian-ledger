using System.Diagnostics;
using System.IdentityModel.Tokens.Jwt;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Serialization;
using MeridianLedger.Core.Abstractions;
using MeridianLedger.Core.Domain;
using MeridianLedger.Core.Resilience;
using MeridianLedger.Infrastructure;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.IdentityModel.Tokens;
using StackExchange.Redis;

namespace MeridianLedger.Api;

public sealed class HostedOutboxRelayService : BackgroundService
{
    private readonly OutboxRelayCoordinator _coordinator;
    private readonly ILogger<HostedOutboxRelayService> _log;

    public HostedOutboxRelayService(OutboxRelayCoordinator coordinator, ILogger<HostedOutboxRelayService> log)
    {
        _coordinator = coordinator;
        _log = log;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var (pub, proc) = await _coordinator.PumpOnceAsync(ct: stoppingToken);
                if (pub == 0 && proc == 0)
                {
                    await Task.Delay(120, stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _log.LogWarning(ex, "Outbox relay iteration warning");
                await Task.Delay(400, stoppingToken);
            }
        }
    }
}

public static class MeridianLedgerHost
{
    public const string DefaultUrl = "http://127.0.0.1:5155";

    public static WebApplication BuildApp(
        string[] args,
        string? dbPath = null,
        string? listenUrl = null,
        string? postgresConn = null,
        string? redisConn = null,
        bool enableBackgroundRelay = true,
        int rateLimitCapacity = 120,
        double rateLimitRefillPerSec = 60,
        int circuitFailureThreshold = 3,
        TimeSpan? circuitOpenDuration = null)
    {
        var cleanArgs = args.Where(a => !string.Equals(a, "--no-browser", StringComparison.OrdinalIgnoreCase)).ToArray();
        var options = new WebApplicationOptions
        {
            Args = cleanArgs,
            ContentRootPath = AppContext.BaseDirectory
        };

        var builder = WebApplication.CreateBuilder(options);
        if (!string.IsNullOrWhiteSpace(listenUrl) || !args.Any(a => a.Contains("--urls", StringComparison.OrdinalIgnoreCase)))
        {
            builder.WebHost.UseUrls(listenUrl ?? DefaultUrl);
        }

        builder.Services.ConfigureHttpJsonOptions(o =>
        {
            o.SerializerOptions.PropertyNamingPolicy = null;
            o.SerializerOptions.Converters.Add(new JsonStringEnumConverter());
        });

        string? pg = postgresConn ?? Environment.GetEnvironmentVariable("MERIDIAN_PG_CONN");
        string? rd = redisConn ?? Environment.GetEnvironmentVariable("MERIDIAN_REDIS_CONN");

        ILedgerStore store = !string.IsNullOrWhiteSpace(pg)
            ? new PostgresLedgerStore(pg)
            : new SqliteLedgerStore(dbPath ?? Environment.GetEnvironmentVariable("MERIDIAN_LEDGER_DB") ?? SqliteLedgerStore.DefaultDatabasePath);
        store.EnsureInitializedAndSeeded();

        IConnectionMultiplexer? redisMux = !string.IsNullOrWhiteSpace(rd)
            ? ConnectionMultiplexer.Connect(rd)
            : null;

        IRateLimiter rateLimiter = redisMux is not null
            ? new RedisLuaRateLimiter(redisMux, rateLimitCapacity, rateLimitRefillPerSec)
            : new InMemoryTokenBucketRateLimiter(rateLimitCapacity, rateLimitRefillPerSec);

        IEventBus eventBus = redisMux is not null
            ? new RedisStreamEventBus(redisMux)
            : new InProcessEventBus();

        var breaker = new CircuitBreaker(circuitFailureThreshold, circuitOpenDuration ?? TimeSpan.FromSeconds(4));
        var bank = new SimulatedDownstreamBankClient();
        var counters = new LedgerTelemetryCounters();
        var coordinator = new OutboxRelayCoordinator(store, eventBus, bank, breaker, counters);

        builder.Services.AddSingleton(store);
        builder.Services.AddSingleton(rateLimiter);
        builder.Services.AddSingleton(eventBus);
        builder.Services.AddSingleton(breaker);
        builder.Services.AddSingleton<IDownstreamBankClient>(bank);
        builder.Services.AddSingleton(counters);
        builder.Services.AddSingleton(coordinator);
        if (redisMux is not null) builder.Services.AddSingleton(redisMux);

        if (enableBackgroundRelay)
        {
            builder.Services.AddHostedService<HostedOutboxRelayService>();
        }

        string? cfgKey = builder.Configuration["Jwt:SigningKey"] ?? Environment.GetEnvironmentVariable("MERIDIAN_LEDGER_JWT_KEY");
        byte[] jwtBytes = string.IsNullOrWhiteSpace(cfgKey) ? RandomNumberGenerator.GetBytes(32) : Encoding.UTF8.GetBytes(cfgKey.PadRight(32, '_'));
        var signingKey = new SymmetricSecurityKey(jwtBytes);

        builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
            .AddJwtBearer(o =>
            {
                o.TokenValidationParameters = new TokenValidationParameters
                {
                    ValidateIssuer = true,
                    ValidateAudience = true,
                    ValidateLifetime = true,
                    ValidateIssuerSigningKey = true,
                    ValidIssuer = "MeridianLedger",
                    ValidAudience = "MeridianLedger.Clients",
                    IssuerSigningKey = signingKey,
                    ClockSkew = TimeSpan.FromMinutes(1)
                };
            });

        builder.Services.AddAuthorizationBuilder()
            .AddPolicy("OperatorOrAdmin", p => p.RequireRole("Admin", "Operator"))
            .AddPolicy("AdminOnly", p => p.RequireRole("Admin"));

        var app = builder.Build();
        app.Lifetime.ApplicationStopping.Register(() => redisMux?.Dispose());

        app.UseDefaultFiles();
        app.UseStaticFiles();
        app.UseAuthentication();
        app.UseAuthorization();

        app.MapGet("/health", () => Results.Ok(new
        {
            status = "ok",
            storage = store.ProviderName,
            rateLimiter = rateLimiter.ProviderName,
            eventBus = eventBus.ProviderName
        }));

        app.MapGet("/metrics", () =>
        {
            var summary = store.GetSummary(rateLimiter.ProviderName, eventBus.ProviderName);
            var (acc, rl, rep, proc, ret, comp) = counters.ReadAll();
            var (p50, p95, p99, max) = counters.RequestLatencies.GetPercentiles();
            var sb = new StringBuilder();
            sb.AppendLine("# HELP meridian_ledger_sagas_completed_total Total completed settlement sagas");
            sb.AppendLine("# TYPE meridian_ledger_sagas_completed_total counter");
            sb.AppendLine($"meridian_ledger_sagas_completed_total {summary.CompletedSagas}");
            sb.AppendLine($"meridian_ledger_sagas_compensated_total {summary.CompensatedSagas}");
            sb.AppendLine($"meridian_ledger_outbox_pending {summary.PendingOutboxCount}");
            sb.AppendLine($"meridian_ledger_dlq_messages {summary.DeadLetterCount}");
            sb.AppendLine($"meridian_ledger_rate_limited_total {rl}");
            sb.AppendLine($"meridian_ledger_idempotent_replays_total {rep}");
            sb.AppendLine($"meridian_ledger_conservation_valid {(summary.ConservationInvariantHolds ? 1 : 0)}");
            sb.AppendLine($"meridian_ledger_latency_p50_ms {p50.ToString(System.Globalization.CultureInfo.InvariantCulture)}");
            sb.AppendLine($"meridian_ledger_latency_p95_ms {p95.ToString(System.Globalization.CultureInfo.InvariantCulture)}");
            sb.AppendLine($"meridian_ledger_latency_p99_ms {p99.ToString(System.Globalization.CultureInfo.InvariantCulture)}");
            sb.AppendLine($"meridian_ledger_latency_max_ms {max.ToString(System.Globalization.CultureInfo.InvariantCulture)}");
            sb.AppendLine($"meridian_ledger_requests_accepted_total {acc}");
            sb.AppendLine($"meridian_ledger_worker_processed_total {proc}");
            sb.AppendLine($"meridian_ledger_worker_retries_total {ret}");
            sb.AppendLine($"meridian_ledger_compensations_total {comp}");
            return Results.Content(sb.ToString(), "text/plain; version=0.0.4; charset=utf-8");
        });

        app.MapPost("/api/auth/login", (LoginRequest req) =>
        {
            string u = req.Username?.Trim().ToLowerInvariant() ?? "";
            (string Pass, string[] Roles)? found = u switch
            {
                "admin" => ("MeridianLedger!2026", ["Admin", "Operator"]),
                "operator" => ("MeridianOp!2026", ["Operator"]),
                _ => null
            };
            if (found is null || !string.Equals(req.Password, found.Value.Pass, StringComparison.Ordinal))
            {
                return Results.Unauthorized();
            }

            var claims = new List<Claim> { new(ClaimTypes.Name, u) };
            claims.AddRange(found.Value.Roles.Select(r => new Claim(ClaimTypes.Role, r)));

            var token = new JwtSecurityToken(
                issuer: "MeridianLedger",
                audience: "MeridianLedger.Clients",
                claims: claims,
                expires: DateTime.UtcNow.AddHours(8),
                signingCredentials: new SigningCredentials(signingKey, SecurityAlgorithms.HmacSha256));

            return Results.Ok(new { Token = new JwtSecurityTokenHandler().WriteToken(token), Username = u, Roles = found.Value.Roles });
        }).AllowAnonymous();

        app.MapGet("/api/telemetry", () =>
        {
            var summary = store.GetSummary(rateLimiter.ProviderName, eventBus.ProviderName);
            var (acc, rl, rep, proc, ret, comp) = counters.ReadAll();
            var (p50, p95, p99, max) = counters.RequestLatencies.GetPercentiles();

            var telemetry = new TelemetrySnapshot(
                summary, breaker.CurrentState, bank.Mode,
                acc, rl, rep, proc, ret, comp,
                p50, p95, p99, max);

            return Results.Ok(new
            {
                Telemetry = telemetry,
                Accounts = store.GetAccounts(),
                Sagas = store.GetSagas(25),
                Outbox = store.GetOutboxMessages(25),
                DeadLetters = store.GetDeadLetters(25),
                Journals = store.GetJournalEntries(15)
            });
        }).AllowAnonymous();

        app.MapPost("/api/settlements", async (HttpContext ctx, StartSettlementRequest req, CancellationToken ct) =>
        {
            long swStart = Stopwatch.GetTimestamp();
            string tenantKey = string.IsNullOrWhiteSpace(req.PayerAccountId) ? "anonymous" : req.PayerAccountId.Trim().ToUpperInvariant();
            bool bypassRateLimit = ctx.Request.Headers.TryGetValue("X-Bypass-RateLimit", out var bv) && bv == "1";
            if (!bypassRateLimit)
            {
                RateLimitDecision rlDecision = await rateLimiter.TryConsumeAsync(tenantKey, 1, ct);
                ctx.Response.Headers["X-RateLimit-Backend"] = rlDecision.Backend;
                ctx.Response.Headers["X-RateLimit-Remaining"] = rlDecision.RemainingTokens.ToString();
                if (!rlDecision.Allowed)
                {
                    counters.IncRateLimited();
                    ctx.Response.Headers["Retry-After"] = Math.Max(1, rlDecision.RetryAfterMs / 1000).ToString();
                    return Results.Json(new { error = "Hız sınırı aşıldı (TokenBucket).", code = "RATE_LIMITED", rlDecision.RetryAfterMs }, statusCode: 429);
                }
            }

            string idempotencyKey = ctx.Request.Headers.TryGetValue("Idempotency-Key", out var ik)
                ? ik.ToString()
                : string.Empty;

            try
            {
                string reqHash = LedgerJson.ComputeRequestHash(req);
                StartSettlementResult res = store.StartSettlementSaga(idempotencyKey, reqHash, req);
                if (res.ReplayedFromIdempotency) counters.IncReplays();
                else counters.IncAccepted();

                ctx.Response.Headers["X-Idempotency-Replay"] = res.ReplayedFromIdempotency ? "true" : "false";
                return Results.Json(res.Saga, statusCode: res.HttpStatusCode);
            }
            catch (LedgerDomainException ex)
            {
                return Results.Json(new { error = ex.Message, code = ex.Code }, statusCode: ex.StatusCode);
            }
            finally
            {
                double elapsedMs = Stopwatch.GetElapsedTime(swStart).TotalMilliseconds;
                counters.RequestLatencies.Record(elapsedMs);
            }
        }).RequireAuthorization("OperatorOrAdmin");

        app.MapPost("/api/admin/chaos/mode", (ChaosModeRequest req) =>
        {
            bank.Mode = req.Mode;
            if (req.ResetCircuitBreaker)
            {
                breaker.Reset();
            }
            return Results.Ok(new { DownstreamMode = bank.Mode, CircuitState = breaker.CurrentState });
        }).RequireAuthorization("AdminOnly");

        app.MapPost("/api/admin/relay/pump", async (CancellationToken ct) =>
        {
            var (pub, proc) = await coordinator.PumpOnceAsync(ct: ct);
            return Results.Ok(new { Published = pub, Processed = proc, CircuitState = breaker.CurrentState });
        }).RequireAuthorization("AdminOnly");

        app.MapPost("/api/admin/dlq/replay", async (long? sequenceId, CancellationToken ct) =>
        {
            int replayed = store.ReplayDeadLetter(sequenceId);
            var (pub, proc) = await coordinator.PumpOnceAsync(ct: ct);
            return Results.Ok(new { ReplayedOutboxRows = replayed, Published = pub, Processed = proc });
        }).RequireAuthorization("AdminOnly");

        app.MapPost("/api/admin/burst", async (BurstRequest req, CancellationToken ct) =>
        {
            int count = Math.Clamp(req.Count, 1, 500);
            int concurrency = Math.Clamp(req.Concurrency, 1, 32);
            long amountKurus = req.AmountKurus > 0 ? req.AmountKurus : 25_00L;
            string payer = string.IsNullOrWhiteSpace(req.PayerAccountId) ? "WALLET-ATLAS" : req.PayerAccountId;
            string merchant = string.IsNullOrWhiteSpace(req.MerchantAccountId) ? "MERCHANT-KARTAL" : req.MerchantAccountId;

            int accepted = 0, rateLimited = 0, errors = 0;
            var sw = Stopwatch.StartNew();

            await Parallel.ForEachAsync(Enumerable.Range(0, count), new ParallelOptions { MaxDegreeOfParallelism = concurrency, CancellationToken = ct }, async (idx, token) =>
            {
                long t0 = Stopwatch.GetTimestamp();
                try
                {
                    if (!req.IgnoreRateLimiter)
                    {
                        var rl = await rateLimiter.TryConsumeAsync(payer, 1, token);
                        if (!rl.Allowed)
                        {
                            counters.IncRateLimited();
                            Interlocked.Increment(ref rateLimited);
                            return;
                        }
                    }

                    var sr = new StartSettlementRequest(payer, merchant, amountKurus, amountKurus / 50);
                    string ik = $"BURST-{Guid.NewGuid():N}";
                    store.StartSettlementSaga(ik, LedgerJson.ComputeRequestHash(sr), sr);
                    counters.IncAccepted();
                    Interlocked.Increment(ref accepted);
                }
                catch
                {
                    Interlocked.Increment(ref errors);
                }
                finally
                {
                    counters.RequestLatencies.Record(Stopwatch.GetElapsedTime(t0).TotalMilliseconds);
                }
            });

            sw.Stop();
            return Results.Ok(new
            {
                TotalRequested = count,
                Accepted = accepted,
                RateLimited = rateLimited,
                Errors = errors,
                ElapsedMs = Math.Round(sw.Elapsed.TotalMilliseconds, 2),
                EffectiveRps = Math.Round(count / Math.Max(0.001, sw.Elapsed.TotalSeconds), 1)
            });
        }).RequireAuthorization("AdminOnly");

        return app;
    }

    public sealed record LoginRequest(string Username, string Password);
    public sealed record ChaosModeRequest(DownstreamSettlementMode Mode, bool ResetCircuitBreaker = false);
    public sealed record BurstRequest(int Count = 80, int Concurrency = 16, long AmountKurus = 2500, string? PayerAccountId = null, string? MerchantAccountId = null, bool IgnoreRateLimiter = true);
}

public partial class Program
{
    public static void Main(string[] args)
    {
        var app = MeridianLedgerHost.BuildApp(args);
        bool noBrowser = args.Any(a => string.Equals(a, "--no-browser", StringComparison.OrdinalIgnoreCase));
        if (!noBrowser)
        {
            app.Lifetime.ApplicationStarted.Register(() =>
            {
                string url = app.Urls.FirstOrDefault() ?? MeridianLedgerHost.DefaultUrl;
                try { Process.Start(new ProcessStartInfo(url) { UseShellExecute = true }); } catch { }
            });
        }
        app.Run();
    }
}
