using System;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Background listen loop for a dedicated pub/sub connection.
/// </summary>
internal sealed class PubSubListener : IAsyncDisposable
{
    private readonly Func<RedisConnection?> _connectionProvider;
    private readonly Action<PubSubMessage> _onMessage;
    private readonly Action<Exception>? _onError;
    private CancellationTokenSource? _cts;
    private Task? _listenTask;
    private readonly object _sync = new();

    public PubSubListener(
        Func<RedisConnection?> connectionProvider,
        Action<PubSubMessage> onMessage,
        Action<Exception>? onError = null)
    {
        _connectionProvider = connectionProvider;
        _onMessage = onMessage;
        _onError = onError;
    }

    public bool IsRunning
    {
        get
        {
            lock (_sync)
                return _listenTask != null && !_listenTask.IsCompleted;
        }
    }

    public void Start()
    {
        lock (_sync)
        {
            if (_listenTask != null && !_listenTask.IsCompleted)
                return;

            _cts = new CancellationTokenSource();
            _listenTask = Task.Run(() => ListenAsync(_cts.Token));
        }
    }

    public async Task StopAsync()
    {
        Task? task;
        CancellationTokenSource? cts;

        lock (_sync)
        {
            cts = _cts;
            task = _listenTask;
            _cts = null;
            _listenTask = null;
        }

        if (cts != null)
        {
            try { cts.Cancel(); } catch { }
            cts.Dispose();
        }

        if (task != null)
        {
            try { await task.ConfigureAwait(false); }
            catch { }
        }
    }

    private async Task ListenAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var connection = _connectionProvider();
            if (connection == null || !connection.IsConnected)
            {
                try { await Task.Delay(50, ct).ConfigureAwait(false); }
                catch (OperationCanceledException) { break; }
                continue;
            }

            try
            {
                var value = await connection.ReadNextAsync(ct).ConfigureAwait(false);
                if (PubSubMessageParser.TryParse(value, out var message) && message != null)
                    _onMessage(message);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _onError?.Invoke(ex);
                try { await Task.Delay(100, ct).ConfigureAwait(false); }
                catch (OperationCanceledException) { break; }
            }
        }
    }

    public async ValueTask DisposeAsync() => await StopAsync().ConfigureAwait(false);
}
