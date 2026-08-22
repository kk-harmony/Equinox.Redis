using System;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level interface for Redis distributed lock operations.
/// </summary>
public interface IRedisLock
{
    /// <summary>
    /// Gets the key used for the lock.
    /// </summary>
    string Key { get; }

    /// <summary>
    /// Gets the lock value (unique identifier for this lock holder).
    /// </summary>
    string LockValue { get; }

    /// <summary>
    /// Gets the lock timeout.
    /// </summary>
    TimeSpan Timeout { get; }

    /// <summary>
    /// Attempts to acquire the lock immediately.
    /// </summary>
    Task<bool> AcquireAsync();

    /// <summary>
    /// Attempts to acquire the lock, retrying until the wait timeout expires.
    /// </summary>
    Task<bool> TryAcquireAsync(TimeSpan waitTimeout);

    /// <summary>
    /// Acquires the lock and returns a disposable scope that releases it.
    /// </summary>
    Task<IAsyncDisposable> AcquireScopedAsync();

    /// <summary>
    /// Releases the lock if held by this instance.
    /// </summary>
    Task<bool> ReleaseAsync();

    /// <summary>
    /// Checks if the lock is currently held by this instance.
    /// </summary>
    Task<bool> IsHeldAsync();

    /// <summary>
    /// Extends the lock timeout.
    /// </summary>
    Task<bool> ExtendAsync(TimeSpan additionalTime);

    /// <summary>
    /// Gets the remaining time to live for the lock.
    /// </summary>
    Task<TimeSpan?> GetTimeToLiveAsync();
}
