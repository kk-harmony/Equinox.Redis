using System;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Sentinel;

/// <summary>
/// Subscribes to Sentinel <c>+switch-master</c> events and notifies on failover.
/// </summary>
internal sealed class SentinelFailoverMonitor : IAsyncDisposable
{
    private readonly ConnectionSettings _settings;
    private readonly string _masterName;
    private readonly (string Host, int Port)[] _sentinels;
    private readonly Action _onSwitchMaster;
    private CancellationTokenSource? _cts;
    private Task? _listenTask;
    private RedisConnection? _connection;
    private volatile bool _disposed;

    public SentinelFailoverMonitor(
        ConnectionSettings settings,
        string masterName,
        (string Host, int Port)[] sentinels,
        Action onSwitchMaster)
    {
        _settings = settings;
        _masterName = masterName;
        _sentinels = sentinels;
        _onSwitchMaster = onSwitchMaster;
    }

    public void Start()
    {
        if (_cts != null)
            return;

        _cts = new CancellationTokenSource();
        _listenTask = ListenLoopAsync(_cts.Token);
    }

    private async Task ListenLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested && !_disposed)
        {
            try
            {
                await SubscribeAndListenAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch
            {
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(2), ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    private async Task SubscribeAndListenAsync(CancellationToken ct)
    {
        foreach (var (host, port) in _sentinels)
        {
            ct.ThrowIfCancellationRequested();

            var settings = SentinelEndpointSettings.Create(_settings, host, port);
            settings.ConnectTimeout = TimeSpan.FromSeconds(3);
            settings.CommandTimeout = TimeSpan.FromSeconds(5);

            var conn = new RedisConnection(settings);
            try
            {
                await conn.ConnectAsync(ct).ConfigureAwait(false);
                var sub = await conn.ExecuteAsync(new[] { "SUBSCRIBE", "+switch-master" }, ct)
                    .ConfigureAwait(false);
                sub.ThrowIfError();

                _connection = conn;

                while (!ct.IsCancellationRequested)
                {
                    var message = await conn.ReadNextAsync(ct).ConfigureAwait(false);
                    if (IsSwitchMasterForUs(message))
                        _onSwitchMaster();
                }

                return;
            }
            catch
            {
                await conn.DisposeAsync().ConfigureAwait(false);
                if (_connection == conn)
                    _connection = null;
            }
        }

        throw new RedisConnectionException("Unable to subscribe to any sentinel for +switch-master");
    }

    private bool IsSwitchMasterForUs(RespValue message)
    {
        var array = message.AsArray();
        if (array == null || array.Length < 3)
            return false;

        // ["message", "+switch-master", "<mastername> <oldip> <oldport> <newip> <newport>"]
        var channel = array[1].AsString();
        if (!string.Equals(channel, "+switch-master", StringComparison.OrdinalIgnoreCase))
            return false;

        var payload = array[2].AsString();
        if (string.IsNullOrEmpty(payload))
            return false;

        var parts = payload.Split(' ');
        return parts.Length >= 1 &&
               string.Equals(parts[0], _masterName, StringComparison.OrdinalIgnoreCase);
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        _cts?.Cancel();
        if (_listenTask != null)
        {
            try { await _listenTask.ConfigureAwait(false); }
            catch { /* ignore */ }
        }

        if (_connection != null)
            await _connection.DisposeAsync().ConfigureAwait(false);

        _cts?.Dispose();
    }
}
