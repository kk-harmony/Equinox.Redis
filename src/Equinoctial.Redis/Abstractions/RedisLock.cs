using System;
using System.Threading.Tasks;
using Equinoctial.Redis.Commands;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level distributed lock abstraction using Redis SET with NX and PX options.
/// </summary>
public sealed class RedisLock : IRedisLock
{
    private readonly RedisClient _client;
    private readonly string _key;
    private readonly string _lockValue;
    private readonly TimeSpan _timeout;

    /// <inheritdoc />
    public string Key => _key;

    /// <inheritdoc />
    public string LockValue => _lockValue;

    /// <inheritdoc />
    public TimeSpan Timeout => _timeout;

    /// <summary>
    /// Creates a new Redis lock with the specified key and timeout.
    /// </summary>
    public RedisLock(RedisClient client, string key, TimeSpan timeout)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _key = key ?? throw new ArgumentNullException(nameof(key));
        _timeout = timeout;
        _lockValue = Guid.NewGuid().ToString("N");
    }

    /// <inheritdoc />
    public async Task<bool> AcquireAsync()
    {
        var result = await _client.Strings.SetWithOptionsAsync(
            _key,
            _lockValue,
            expiry: _timeout,
            condition: SetCondition.NotExists);

        return result;
    }

    /// <inheritdoc />
    public async Task<bool> TryAcquireAsync(TimeSpan waitTimeout)
    {
        var deadline = DateTime.UtcNow.Add(waitTimeout);
        var delay = TimeSpan.FromMilliseconds(50);

        while (DateTime.UtcNow < deadline)
        {
            if (await AcquireAsync())
                return true;

            var remaining = deadline - DateTime.UtcNow;
            if (remaining <= TimeSpan.Zero)
                break;

            var actualDelay = remaining < delay ? remaining : delay;
            await Task.Delay(actualDelay);
        }

        return false;
    }

    /// <inheritdoc />
    public async Task<IAsyncDisposable> AcquireScopedAsync()
    {
        if (!await AcquireAsync())
            throw new InvalidOperationException($"Failed to acquire lock: {_key}");

        return new LockScope(this);
    }

    /// <inheritdoc />
    public async Task<bool> ReleaseAsync()
    {
        var result = await _client.ExecuteAsync(new[]
        {
            "EVAL",
            "if redis.call('get',KEYS[1])==ARGV[1] then return redis.call('del',KEYS[1]) else return 0 end",
            "1",
            _key,
            _lockValue
        }).ConfigureAwait(false);

        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <inheritdoc />
    public async Task<bool> IsHeldAsync()
    {
        var currentValue = await _client.Strings.GetAsync(_key);
        return currentValue == _lockValue;
    }

    /// <inheritdoc />
    public async Task<bool> ExtendAsync(TimeSpan additionalTime)
    {
        var ms = ((long)additionalTime.TotalMilliseconds).ToString(System.Globalization.CultureInfo.InvariantCulture);
        var result = await _client.ExecuteAsync(new[]
        {
            "EVAL",
            "if redis.call('get',KEYS[1])==ARGV[1] then return redis.call('pexpire',KEYS[1],ARGV[2]) else return 0 end",
            "1",
            _key,
            _lockValue,
            ms
        }).ConfigureAwait(false);

        result.ThrowIfError();
        return result.AsInteger() == 1;
    }

    /// <inheritdoc />
    public async Task<TimeSpan?> GetTimeToLiveAsync()
    {
        var ttl = await _client.Keys.TtlAsync(_key);

        if (ttl < 0)
            return null;

        return TimeSpan.FromSeconds(ttl);
    }

    private sealed class LockScope : IAsyncDisposable
    {
        private readonly RedisLock _lock;
        private bool _disposed;

        public LockScope(RedisLock @lock)
        {
            _lock = @lock;
        }

        public async ValueTask DisposeAsync()
        {
            if (!_disposed)
            {
                _disposed = true;
                await _lock.ReleaseAsync();
            }
        }
    }
}
