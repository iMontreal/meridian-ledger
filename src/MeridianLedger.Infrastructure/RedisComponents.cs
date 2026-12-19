using System.Collections.Concurrent;
using System.Threading.Channels;
using MeridianLedger.Core.Abstractions;
using MeridianLedger.Core.Domain;
using StackExchange.Redis;

namespace MeridianLedger.Infrastructure;

public sealed class InProcessEventBus : IEventBus
{
    private readonly Channel<BusEnvelope> _channel = Channel.CreateUnbounded<BusEnvelope>(new UnboundedChannelOptions { SingleReader = false, SingleWriter = false });

    public string ProviderName => "InProcessChannelBus";

    public async Task PublishAsync(OutboxMessageRecord message, CancellationToken ct = default)
    {
        var env = new BusEnvelope(message.MessageId, message.MessageId, message.EventType, message.PayloadJson);
        await _channel.Writer.WriteAsync(env, ct);
    }

    public Task<IReadOnlyList<BusEnvelope>> ConsumeAsync(string consumerGroup, int maxCount, CancellationToken ct = default)
    {
        var list = new List<BusEnvelope>();
        while (list.Count < maxCount && _channel.Reader.TryRead(out var item))
        {
            list.Add(item);
        }
        return Task.FromResult<IReadOnlyList<BusEnvelope>>(list);
    }

    public Task AckAsync(string consumerGroup, string receiptId, CancellationToken ct = default) => Task.CompletedTask;
}

public sealed class RedisLuaRateLimiter : IRateLimiter
{
    private const string TokenBucketLua = """
        local key = KEYS[1]
        local capacity = tonumber(ARGV[1])
        local refill_rate = tonumber(ARGV[2])
        local requested = tonumber(ARGV[3])
        local now_ms = tonumber(ARGV[4])

        local data = redis.call('HMGET', key, 'tokens', 'ts')
        local tokens = tonumber(data[1])
        local last_ts = tonumber(data[2])
        if tokens == nil then
            tokens = capacity
            last_ts = now_ms
        else
            local elapsed = math.max(0, (now_ms - last_ts) / 1000.0)
            tokens = math.min(capacity, tokens + (elapsed * refill_rate))
            last_ts = now_ms
        end

        local allowed = 0
        local retry_ms = 0
        if tokens >= requested then
            tokens = tokens - requested
            allowed = 1
        else
            retry_ms = math.ceil(((requested - tokens) / refill_rate) * 1000.0)
            if retry_ms < 50 then retry_ms = 50 end
        end

        redis.call('HMSET', key, 'tokens', tostring(tokens), 'ts', tostring(last_ts))
        redis.call('PEXPIRE', key, math.ceil((capacity / refill_rate) * 2000))
        return { allowed, math.floor(tokens), retry_ms }
        """;

    private readonly IConnectionMultiplexer _redis;
    private readonly int _capacity;
    private readonly double _refillPerSecond;

    public RedisLuaRateLimiter(IConnectionMultiplexer redis, int capacity = 60, double refillPerSecond = 30)
    {
        _redis = redis;
        _capacity = capacity;
        _refillPerSecond = refillPerSecond;
    }

    public string ProviderName => "Redis Lua TokenBucket";

    public async Task<RateLimitDecision> TryConsumeAsync(string tenantKey, int tokens = 1, CancellationToken ct = default)
    {
        IDatabase db = _redis.GetDatabase();
        long nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        RedisResult res = await db.ScriptEvaluateAsync(
            TokenBucketLua,
            [(RedisKey)$"rl:tb:{tenantKey}"],
            [_capacity, _refillPerSecond, tokens, nowMs]);

        long[] arr = (long[])res!;
        return new RateLimitDecision(
            Allowed: arr[0] == 1,
            RemainingTokens: (int)arr[1],
            Capacity: _capacity,
            RetryAfterMs: (int)arr[2],
            Backend: ProviderName);
    }
}

public sealed class RedisStreamEventBus : IEventBus
{
    private const string StreamKey = "meridian:ledger:settlements";
    private readonly IConnectionMultiplexer _redis;
    private readonly string _consumerName;
    private readonly ConcurrentDictionary<string, bool> _groupInitialized = new(StringComparer.Ordinal);

    public RedisStreamEventBus(IConnectionMultiplexer redis, string? consumerName = null)
    {
        _redis = redis;
        _consumerName = consumerName ?? $"worker-{Environment.ProcessId}";
    }

    public string ProviderName => "Redis Streams (XADD/XREADGROUP)";

    public async Task PublishAsync(OutboxMessageRecord message, CancellationToken ct = default)
    {
        IDatabase db = _redis.GetDatabase();
        await db.StreamAddAsync(
            StreamKey,
            [
                new NameValueEntry("msgId", message.MessageId),
                new NameValueEntry("eventType", message.EventType),
                new NameValueEntry("payload", message.PayloadJson)
            ]);
    }

    public async Task<IReadOnlyList<BusEnvelope>> ConsumeAsync(string consumerGroup, int maxCount, CancellationToken ct = default)
    {
        IDatabase db = _redis.GetDatabase();
        if (_groupInitialized.TryAdd(consumerGroup, true))
        {
            try { await db.StreamCreateConsumerGroupAsync(StreamKey, consumerGroup, "0-0", createStream: true); }
            catch (RedisServerException ex) when (ex.Message.Contains("BUSYGROUP", StringComparison.OrdinalIgnoreCase)) { }
        }

        StreamEntry[] entries = await db.StreamReadGroupAsync(StreamKey, consumerGroup, _consumerName, ">", count: maxCount);
        var list = new List<BusEnvelope>(entries.Length);
        foreach (var e in entries)
        {
            string msgId = e["msgId"].ToString();
            string eventType = e["eventType"].ToString();
            string payload = e["payload"].ToString();
            list.Add(new BusEnvelope(e.Id.ToString(), msgId, eventType, payload));
        }
        return list;
    }

    public Task AckAsync(string consumerGroup, string receiptId, CancellationToken ct = default) =>
        _redis.GetDatabase().StreamAcknowledgeAsync(StreamKey, consumerGroup, receiptId);
}
