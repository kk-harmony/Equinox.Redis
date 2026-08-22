using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Connection;

/// <summary>
/// Shares one Redis connection across concurrent non-blocking commands using a firehose
/// writer (batched writes + single flush) and ordered reply matching.
/// </summary>
internal sealed class MultiplexedConnection : IAsyncDisposable, IDisposable
{
    private static readonly TimeSpan DeadlineScanPeriod = TimeSpan.FromMilliseconds(250);

    private readonly ConnectionSettings _settings;
    private readonly object _pendingLock = new();
    private readonly Queue<MultiplexResultSource> _pending = new();
    private readonly HashSet<MultiplexResultSource> _waiters = new();
    private readonly SemaphoreSlim _connectLock = new(1, 1);

    private Channel<WorkItem>? _sendQueue;
    private RedisConnection? _connection;
    private CancellationTokenSource? _ioCts;
    private Timer? _deadlineTimer;
    private Task? _readTask;
    private Task? _writeTask;
    private volatile bool _disposed;

    private readonly struct WorkItem
    {
        public WorkItem(MultiplexResultSource source, string[] command)
        {
            Source = source;
            StringCommand = command;
            BinaryCommand = null;
            BinaryArgs = null;
        }

        public WorkItem(MultiplexResultSource source, string command, byte[][] args)
        {
            Source = source;
            StringCommand = null;
            BinaryCommand = command;
            BinaryArgs = args;
        }

        public MultiplexResultSource Source { get; }
        public string[]? StringCommand { get; }
        public string? BinaryCommand { get; }
        public byte[][]? BinaryArgs { get; }
    }

    public MultiplexedConnection(ConnectionSettings settings)
    {
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));
    }

    /// <summary>Gets whether the underlying socket is connected.</summary>
    public bool IsConnected => !_disposed && _connection?.IsConnected == true;

    internal void RegisterWaiter(MultiplexResultSource source)
    {
        lock (_pendingLock)
            _waiters.Add(source);
    }

    internal void UnregisterWaiter(MultiplexResultSource source)
    {
        lock (_pendingLock)
            _waiters.Remove(source);
    }

    /// <summary>Ensures the multiplex socket is connected and I/O loops are running.</summary>
    public async Task EnsureConnectedAsync(CancellationToken ct = default)
    {
        ThrowIfDisposed();
        if (IsConnected && _sendQueue != null)
            return;

        await _connectLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ThrowIfDisposed();
            if (IsConnected && _sendQueue != null)
                return;

            await ConnectNewAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _connectLock.Release();
        }
    }

    /// <summary>Executes a command on the shared connection.</summary>
    public ValueTask<RespValue> ExecuteAsync(string[] command, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        if (IsConnected && _sendQueue != null)
            return Enqueue(new WorkItemBuilder(command), command, ct);

        return ExecuteSlowAsync(new WorkItemBuilder(command), command, ct);
    }

    /// <summary>Executes a binary-arg command on the shared connection.</summary>
    public ValueTask<RespValue> ExecuteAsync(string command, byte[][] args, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        if (IsConnected && _sendQueue != null)
            return Enqueue(new WorkItemBuilder(command, args), commandArray: null, ct, commandTimeoutName: command);

        return ExecuteSlowAsync(new WorkItemBuilder(command, args), commandArray: null, ct, commandTimeoutName: command);
    }

    private async ValueTask<RespValue> ExecuteSlowAsync(
        WorkItemBuilder builder,
        string[]? commandArray,
        CancellationToken ct,
        string? commandTimeoutName = null)
    {
        await EnsureConnectedAsync(ct).ConfigureAwait(false);
        return await Enqueue(builder, commandArray, ct, commandTimeoutName).ConfigureAwait(false);
    }

    private ValueTask<RespValue> Enqueue(
        WorkItemBuilder builder,
        string[]? commandArray,
        CancellationToken ct,
        string? commandTimeoutName = null)
    {
        ThrowIfDisposed();

        var policy = commandArray != null
            ? CommandTimeoutPolicy.Resolve(commandArray, _settings.CommandTimeout)
            : new CommandTimeoutPolicy.Resolution(true, _settings.CommandTimeout);

        var source = MultiplexResultSource.Rent();
        var deadline = policy.ApplyTimeout
            ? MultiplexResultSource.ComputeDeadlineTimestamp(policy.Timeout)
            : 0;
        source.Prepare(deadline, commandTimeoutName ?? commandArray?[0], this, ct);

        var queue = _sendQueue;
        if (queue == null)
        {
            source.TrySetException(new RedisConnectionException("Multiplex send queue is not available"));
            return source.GetValueTask();
        }

        var item = builder.Create(source);
        if (!queue.Writer.TryWrite(item))
        {
            source.TrySetException(new RedisConnectionException("Failed to enqueue multiplex command"));
            return source.GetValueTask();
        }

        return source.GetValueTask();
    }

    private async Task ConnectNewAsync(CancellationToken ct)
    {
        Invalidate(new RedisConnectionException("Reconnecting multiplex socket"));

        var connection = new RedisConnection(_settings);
        try
        {
            await connection.ConnectAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            connection.Dispose();
            throw;
        }

        var queue = Channel.CreateUnbounded<WorkItem>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = false
        });

        _connection = connection;
        _sendQueue = queue;
        _ioCts = new CancellationTokenSource();
        var token = _ioCts.Token;
        _writeTask = Task.Run(() => WriteLoopAsync(connection, queue.Reader, token), CancellationToken.None);
        _readTask = Task.Run(() => ReadLoopAsync(connection, token), CancellationToken.None);
        _deadlineTimer = new Timer(ScanDeadlines, null, DeadlineScanPeriod, DeadlineScanPeriod);
    }

    private void ScanDeadlines(object? _)
    {
        if (_disposed)
            return;

        MultiplexResultSource? timedOut = null;
        var now = Stopwatch.GetTimestamp();
        lock (_pendingLock)
        {
            foreach (var waiter in _waiters)
            {
                if (waiter.IsPastDeadline(now))
                {
                    timedOut = waiter;
                    break;
                }
            }
        }

        if (timedOut == null)
            return;

        if (timedOut.TrySetTimeout())
        {
            Invalidate(new RedisConnectionException(
                "Multiplex connection invalidated after command timeout"));
        }
    }

    private async Task WriteLoopAsync(
        RedisConnection connection,
        ChannelReader<WorkItem> reader,
        CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                WorkItem first;
                try
                {
                    first = await reader.ReadAsync(ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch (ChannelClosedException)
                {
                    break;
                }

                var wrote = 0;
                if (!await WriteOneAsync(connection, first, ct).ConfigureAwait(false))
                    return;
                wrote++;

                while (reader.TryRead(out var next))
                {
                    if (!await WriteOneAsync(connection, next, ct).ConfigureAwait(false))
                        return;
                    wrote++;
                }

                if (wrote > 0)
                {
                    try
                    {
                        await connection.FlushForMultiplexAsync(ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        Invalidate(ex is RedisConnectionException rce
                            ? rce
                            : new RedisConnectionException("Multiplex flush failed", ex));
                        return;
                    }
                }
            }
        }
        catch (Exception ex)
        {
            Invalidate(ex is RedisConnectionException rce
                ? rce
                : new RedisConnectionException("Multiplex write loop failed", ex));
        }
    }

    private async Task<bool> WriteOneAsync(RedisConnection connection, WorkItem item, CancellationToken ct)
    {
        lock (_pendingLock)
            _pending.Enqueue(item.Source);

        try
        {
            if (item.StringCommand != null)
                await connection.WriteCommandForMultiplexAsync(item.StringCommand, ct).ConfigureAwait(false);
            else
                await connection.WriteCommandForMultiplexAsync(item.BinaryCommand!, item.BinaryArgs!, ct).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            item.Source.TrySetException(new OperationCanceledException(ct));
            return false;
        }
        catch (Exception ex)
        {
            Invalidate(ex is RedisConnectionException rce
                ? rce
                : new RedisConnectionException("Multiplex write failed", ex));
            return false;
        }
    }

    private async Task ReadLoopAsync(RedisConnection connection, CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                RespValue value;
                try
                {
                    value = await connection.ReadNextAsync(ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    Invalidate(ex is RedisConnectionException rce
                        ? rce
                        : new RedisConnectionException("Multiplex read failed", ex));
                    break;
                }

                MultiplexResultSource? source = null;
                lock (_pendingLock)
                {
                    if (_pending.Count > 0)
                        source = _pending.Dequeue();
                }

                source?.TrySetResult(value);
            }
        }
        catch (Exception ex)
        {
            Invalidate(ex is RedisConnectionException rce
                ? rce
                : new RedisConnectionException("Multiplex read loop failed", ex));
        }
    }

    /// <summary>Faults pending waiters and drops the socket.</summary>
    public void Invalidate(Exception? error = null)
    {
        var ex = error ?? new RedisConnectionException("Multiplex connection lost");

        var timer = Interlocked.Exchange(ref _deadlineTimer, null);
        try { timer?.Dispose(); } catch { /* ignore */ }

        var queue = Interlocked.Exchange(ref _sendQueue, null);
        try { queue?.Writer.TryComplete(); } catch { /* ignore */ }

        MultiplexResultSource[] waiters;
        lock (_pendingLock)
        {
            waiters = new MultiplexResultSource[_waiters.Count];
            _waiters.CopyTo(waiters);
            _waiters.Clear();
            _pending.Clear();
        }

        foreach (var waiter in waiters)
            waiter.TrySetException(ex);

        if (queue != null)
        {
            while (queue.Reader.TryRead(out var item))
                item.Source.TrySetException(ex);
        }

        var cts = _ioCts;
        _ioCts = null;
        try { cts?.Cancel(); } catch { /* ignore */ }
        cts?.Dispose();

        var connection = _connection;
        _connection = null;
        try { connection?.Dispose(); } catch { /* ignore */ }

        _writeTask = null;
        _readTask = null;
    }

    private void ThrowIfDisposed()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(MultiplexedConnection));
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        Invalidate(new ObjectDisposedException(nameof(MultiplexedConnection)));
        _connectLock.Dispose();
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        Invalidate(new ObjectDisposedException(nameof(MultiplexedConnection)));

        var writeTask = _writeTask;
        var readTask = _readTask;
        if (writeTask != null)
        {
            try { await writeTask.ConfigureAwait(false); } catch { /* ignore */ }
        }

        if (readTask != null)
        {
            try { await readTask.ConfigureAwait(false); } catch { /* ignore */ }
        }

        _connectLock.Dispose();
    }

    private readonly struct WorkItemBuilder
    {
        private readonly string[]? _stringCommand;
        private readonly string? _binaryCommand;
        private readonly byte[][]? _binaryArgs;

        public WorkItemBuilder(string[] command)
        {
            _stringCommand = command;
            _binaryCommand = null;
            _binaryArgs = null;
        }

        public WorkItemBuilder(string command, byte[][] args)
        {
            _stringCommand = null;
            _binaryCommand = command;
            _binaryArgs = args;
        }

        public WorkItem Create(MultiplexResultSource source)
            => _stringCommand != null
                ? new WorkItem(source, _stringCommand)
                : new WorkItem(source, _binaryCommand!, _binaryArgs!);
    }
}
