using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Connection;

/// <summary>
/// Pooled <see cref="IValueTaskSource{TResult}"/> used for multiplex reply waiters.
/// </summary>
internal sealed class MultiplexResultSource : IValueTaskSource<RespValue>
{
    private static readonly ConcurrentBag<MultiplexResultSource> Pool = new();
    private static int _pooledCount;
    private const int MaxPoolSize = 1024;

    private RespValue _result;
    private Exception? _error;
    private Action<object?>? _continuation;
    private object? _continuationState;
    private short _version;
    private int _state; // 0 pending, 1 success, 2 faulted
    private long _deadlineTimestamp;
    private string? _commandName;
    private MultiplexedConnection? _owner;
    private CancellationToken _callerToken;
    private CancellationTokenRegistration _cancelRegistration;
    private bool _isTimeout;

    public long DeadlineTimestamp => Volatile.Read(ref _deadlineTimestamp);

    public bool HasDeadline => DeadlineTimestamp != 0;

    public static MultiplexResultSource Rent()
    {
        if (Pool.TryTake(out var source))
        {
            Interlocked.Decrement(ref _pooledCount);
            return source;
        }

        return new MultiplexResultSource();
    }

    public static long ComputeDeadlineTimestamp(TimeSpan timeout)
    {
        if (timeout <= TimeSpan.Zero)
            return 0;

        var delta = (long)(timeout.TotalSeconds * Stopwatch.Frequency);
        return Stopwatch.GetTimestamp() + delta;
    }

    public void Prepare(
        long deadlineTimestamp,
        string? commandName,
        MultiplexedConnection? owner,
        CancellationToken callerToken)
    {
        _deadlineTimestamp = deadlineTimestamp;
        _commandName = commandName;
        _owner = owner;
        _callerToken = callerToken;
        _isTimeout = false;
        _error = null;
        _result = default;
        _continuation = null;
        _continuationState = null;
        Volatile.Write(ref _state, 0);

        owner?.RegisterWaiter(this);

        if (callerToken.CanBeCanceled)
        {
            _cancelRegistration = callerToken.Register(
                static state => ((MultiplexResultSource)state!).OnCallerCanceled(),
                this);
        }
    }

    public ValueTask<RespValue> GetValueTask() => new(this, _version);

    public bool TrySetResult(RespValue value)
    {
        if (Interlocked.CompareExchange(ref _state, 1, 0) != 0)
            return false;

        _result = value;
        SignalCompletion();
        return true;
    }

    public bool TrySetException(Exception exception)
    {
        if (Interlocked.CompareExchange(ref _state, 2, 0) != 0)
            return false;

        _error = exception;
        SignalCompletion();
        return true;
    }

    public bool TrySetTimeout()
    {
        if (Interlocked.CompareExchange(ref _state, 2, 0) != 0)
            return false;

        _isTimeout = true;
        _error = CreateTimeoutException();
        SignalCompletion();
        return true;
    }

    public bool IsPastDeadline(long nowTimestamp)
    {
        var deadline = DeadlineTimestamp;
        return deadline != 0 && nowTimestamp >= deadline;
    }

    private void OnCallerCanceled()
    {
        if (_callerToken.IsCancellationRequested && TrySetException(new OperationCanceledException(_callerToken)))
        {
            _owner?.Invalidate(new RedisConnectionException(
                "Multiplex connection invalidated after command cancellation"));
        }
    }

    private void SignalCompletion()
    {
        DetachFromOwner();
        DisposeCancelRegistration();

        var continuation = Interlocked.Exchange(ref _continuation, null);
        var state = _continuationState;
        _continuationState = null;
        continuation?.Invoke(state);
    }

    private void DetachFromOwner()
    {
        var owner = Interlocked.Exchange(ref _owner, null);
        owner?.UnregisterWaiter(this);
    }

    private void DisposeCancelRegistration()
    {
        _cancelRegistration.Dispose();
        _cancelRegistration = default;
        _callerToken = default;
    }

    private Exception CreateTimeoutException()
        => new RedisTimeoutException(
            _commandName != null
                ? $"Command '{_commandName}' timed out"
                : "Command timed out");

    private void ReturnToPool()
    {
        DisposeCancelRegistration();
        _owner = null;
        _deadlineTimestamp = 0;
        _commandName = null;
        _result = default;
        _error = null;
        _continuation = null;
        _continuationState = null;
        _isTimeout = false;
        Volatile.Write(ref _state, 0);

        unchecked { _version++; }

        if (Interlocked.Increment(ref _pooledCount) <= MaxPoolSize)
            Pool.Add(this);
        else
            Interlocked.Decrement(ref _pooledCount);
    }

    public RespValue GetResult(short token)
    {
        if (token != _version)
            throw new InvalidOperationException("Invalid ValueTask token for MultiplexResultSource");

        var state = Volatile.Read(ref _state);
        var result = _result;
        var error = _error;
        var isTimeout = _isTimeout;
        var commandName = _commandName;

        ReturnToPool();

        if (state == 1)
            return result;

        if (state == 2)
        {
            if (isTimeout)
            {
                throw new RedisTimeoutException(
                    commandName != null
                        ? $"Command '{commandName}' timed out"
                        : "Command timed out");
            }

            if (error == null)
                throw new RedisConnectionException("Multiplex command failed");

            ExceptionDispatchInfo.Capture(error).Throw();
        }

        throw new InvalidOperationException("MultiplexResultSource is not completed");
    }

    public ValueTaskSourceStatus GetStatus(short token)
    {
        if (token != _version)
            throw new InvalidOperationException("Invalid ValueTask token for MultiplexResultSource");

        return Volatile.Read(ref _state) switch
        {
            0 => ValueTaskSourceStatus.Pending,
            1 => ValueTaskSourceStatus.Succeeded,
            _ => _error is OperationCanceledException
                ? ValueTaskSourceStatus.Canceled
                : ValueTaskSourceStatus.Faulted
        };
    }

    public void OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags)
    {
        if (token != _version)
            throw new InvalidOperationException("Invalid ValueTask token for MultiplexResultSource");

        if (Volatile.Read(ref _state) != 0)
        {
            continuation(state);
            return;
        }

        _continuationState = state;
        var previous = Interlocked.CompareExchange(ref _continuation, continuation, null);
        if (previous != null)
        {
            // Already completed between check and exchange, or double OnCompleted.
            if (Volatile.Read(ref _state) != 0)
            {
                continuation(state);
                return;
            }

            throw new InvalidOperationException("Multiple awaiters are not supported");
        }

        if (Volatile.Read(ref _state) != 0)
        {
            previous = Interlocked.Exchange(ref _continuation, null);
            if (previous != null)
                previous(state);
        }
    }
}
