using System.Collections.Concurrent;
using MeridianLedger.Core.Abstractions;
using MeridianLedger.Core.Domain;

namespace MeridianLedger.Core.Resilience;

public sealed class CircuitBreaker
{
    private readonly object _gate = new();
    private readonly int _failureThreshold;
    private readonly TimeSpan _openDuration;

    private CircuitState _state = CircuitState.Closed;
    private int _consecutiveFailures;
    private DateTime _openedAtUtc;

    public CircuitBreaker(int failureThreshold = 3, TimeSpan? openDuration = null)
    {
        if (failureThreshold <= 0) throw new ArgumentOutOfRangeException(nameof(failureThreshold));
        _failureThreshold = failureThreshold;
        _openDuration = openDuration ?? TimeSpan.FromSeconds(5);
    }

    public CircuitState CurrentState
    {
        get
        {
            lock (_gate)
            {
                if (_state == CircuitState.Open && DateTime.UtcNow - _openedAtUtc >= _openDuration)
                {
                    _state = CircuitState.HalfOpen;
                }
                return _state;
            }
        }
    }

    public bool AllowAttempt()
    {
        lock (_gate)
        {
            if (_state == CircuitState.Open)
            {
                if (DateTime.UtcNow - _openedAtUtc >= _openDuration)
                {
                    _state = CircuitState.HalfOpen;
                    return true;
                }
                return false;
            }
            return true;
        }
    }

    public void RecordSuccess()
    {
        lock (_gate)
        {
            _consecutiveFailures = 0;
            _state = CircuitState.Closed;
        }
    }

    public void RecordFailure()
    {
        lock (_gate)
        {
            _consecutiveFailures++;
            if (_state == CircuitState.HalfOpen || _consecutiveFailures >= _failureThreshold)
            {
                _state = CircuitState.Open;
                _openedAtUtc = DateTime.UtcNow;
            }
        }
    }

    public void Reset()
    {
        lock (_gate)
        {
            _consecutiveFailures = 0;
            _state = CircuitState.Closed;
        }
    }
}

public sealed class InMemoryTokenBucketRateLimiter : IRateLimiter
{
    private sealed class Bucket
    {
        public double Tokens;
        public long LastTicks;
    }

    private readonly ConcurrentDictionary<string, Bucket> _buckets = new(StringComparer.Ordinal);
    private readonly int _capacity;
    private readonly double _refillPerSecond;

    public InMemoryTokenBucketRateLimiter(int capacity = 60, double refillPerSecond = 30)
    {
        _capacity = capacity;
        _refillPerSecond = refillPerSecond;
    }

    public string ProviderName => "InMemoryTokenBucket";

    public Task<RateLimitDecision> TryConsumeAsync(string tenantKey, int tokens = 1, CancellationToken ct = default)
    {
        long nowTicks = Environment.TickCount64;
        Bucket bucket = _buckets.GetOrAdd(tenantKey, _ => new Bucket { Tokens = _capacity, LastTicks = nowTicks });

        lock (bucket)
        {
            double elapsedSec = Math.Max(0, (nowTicks - bucket.LastTicks) / 1000.0);
            bucket.Tokens = Math.Min(_capacity, bucket.Tokens + elapsedSec * _refillPerSecond);
            bucket.LastTicks = nowTicks;

            if (bucket.Tokens >= tokens)
            {
                bucket.Tokens -= tokens;
                return Task.FromResult(new RateLimitDecision(true, (int)Math.Floor(bucket.Tokens), _capacity, 0, ProviderName));
            }

            double missing = tokens - bucket.Tokens;
            int retryMs = (int)Math.Ceiling((missing / _refillPerSecond) * 1000.0);
            return Task.FromResult(new RateLimitDecision(false, 0, _capacity, Math.Max(retryMs, 50), ProviderName));
        }
    }
}

public sealed class LatencyRingBuffer
{
    private readonly double[] _samples;
    private readonly object _gate = new();
    private int _index;
    private int _count;

    public LatencyRingBuffer(int capacity = 4096)
    {
        _samples = new double[capacity];
    }

    public void Record(double elapsedMs)
    {
        lock (_gate)
        {
            _samples[_index] = elapsedMs;
            _index = (_index + 1) % _samples.Length;
            if (_count < _samples.Length) _count++;
        }
    }

    public (double P50, double P95, double P99, double Max) GetPercentiles()
    {
        double[] copy;
        lock (_gate)
        {
            if (_count == 0) return (0, 0, 0, 0);
            copy = new double[_count];
            Array.Copy(_samples, copy, _count);
        }

        Array.Sort(copy);
        return (
            Math.Round(Percentile(copy, 0.50), 3),
            Math.Round(Percentile(copy, 0.95), 3),
            Math.Round(Percentile(copy, 0.99), 3),
            Math.Round(copy[^1], 3)
        );
    }

    private static double Percentile(double[] sorted, double p)
    {
        if (sorted.Length == 1) return sorted[0];
        double idx = p * (sorted.Length - 1);
        int lo = (int)Math.Floor(idx);
        int hi = (int)Math.Ceiling(idx);
        double frac = idx - lo;
        return sorted[lo] + (sorted[hi] - sorted[lo]) * frac;
    }
}

public sealed class LedgerTelemetryCounters
{
    private long _accepted;
    private long _rateLimited;
    private long _replays;
    private long _workerProcessed;
    private long _workerRetries;
    private long _compensations;

    public LatencyRingBuffer RequestLatencies { get; } = new(8192);

    public void IncAccepted() => Interlocked.Increment(ref _accepted);
    public void IncRateLimited() => Interlocked.Increment(ref _rateLimited);
    public void IncReplays() => Interlocked.Increment(ref _replays);
    public void IncWorkerProcessed() => Interlocked.Increment(ref _workerProcessed);
    public void IncWorkerRetries() => Interlocked.Increment(ref _workerRetries);
    public void IncCompensations() => Interlocked.Increment(ref _compensations);

    public (long Accepted, long RateLimited, long Replays, long WorkerProcessed, long WorkerRetries, long Compensations) ReadAll() =>
        (
            Interlocked.Read(ref _accepted),
            Interlocked.Read(ref _rateLimited),
            Interlocked.Read(ref _replays),
            Interlocked.Read(ref _workerProcessed),
            Interlocked.Read(ref _workerRetries),
            Interlocked.Read(ref _compensations)
        );
}

public sealed class SimulatedDownstreamBankClient : IDownstreamBankClient
{
    private int _mode = (int)DownstreamSettlementMode.Healthy;

    public DownstreamSettlementMode Mode
    {
        get => (DownstreamSettlementMode)Volatile.Read(ref _mode);
        set => Volatile.Write(ref _mode, (int)value);
    }

    public async Task<(bool Accepted, string Message)> AuthorizeSettlementAsync(SettlementRequestedEvent evt, CancellationToken ct = default)
    {
        return Mode switch
        {
            DownstreamSettlementMode.AlwaysFail => (false, "BANK_REJECT_503: Karşı banka mutabakat servisi erişilemiyor."),
            DownstreamSettlementMode.Flaky50Percent when Random.Shared.Next(2) == 0 =>
                (false, "BANK_TRANSIENT_TIMEOUT: Geçici gateway zaman aşımı."),
            DownstreamSettlementMode.SlowLatency => await DelayOkAsync(ct),
            _ => (true, "BANK_SETTLED_OK")
        };
    }

    private static async Task<(bool Accepted, string Message)> DelayOkAsync(CancellationToken ct)
    {
        await Task.Delay(350, ct);
        return (true, "BANK_SETTLED_SLOW_OK");
    }
}
