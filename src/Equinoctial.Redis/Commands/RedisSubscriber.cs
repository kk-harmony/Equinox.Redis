using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Diagnostics;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Production Redis pub/sub subscriber using a dedicated connection and receive loop.
/// </summary>
public sealed class RedisSubscriber : IAsyncDisposable
{
    private readonly ConnectionSettings _settings;
    private readonly SubscriptionState _state = new();
    private readonly SemaphoreSlim _commandLock = new(1, 1);
    private readonly PubSubReconnector _reconnector;

    private RedisConnection? _connection;
    private PubSubListener? _listener;
    private volatile bool _disposed;

    /// <summary>Raised when a channel or pattern message is received.</summary>
    public event EventHandler<RedisMessageEventArgs>? MessageReceived;

    /// <summary>Raised when the subscription connection fails.</summary>
    public event EventHandler<Exception>? ConnectionError;

    /// <summary>Gets whether the dedicated connection is connected.</summary>
    public bool IsConnected => _connection?.IsConnected == true;

    /// <summary>Gets the channels currently subscribed.</summary>
    public IReadOnlyCollection<string> Channels => _state.SnapshotChannels();

    /// <summary>Gets the patterns currently subscribed.</summary>
    public IReadOnlyCollection<string> Patterns => _state.SnapshotPatterns();

    /// <summary>
    /// Creates a subscriber that will use a dedicated connection.
    /// </summary>
    public RedisSubscriber(ConnectionSettings settings)
    {
        _settings = settings?.Clone() ?? throw new ArgumentNullException(nameof(settings));
        _settings.MaxPoolSize = 1;
        _settings.MinPoolSize = 1;

        _reconnector = new PubSubReconnector(
            _settings,
            ReconnectAndResubscribeAsync,
            ex => ConnectionError?.Invoke(this, ex));
    }

    /// <summary>Connects and starts the receive loop.</summary>
    public async Task ConnectAsync(CancellationToken ct = default)
    {
        ThrowIfDisposed();
        await EnsureConnectedAsync(ct).ConfigureAwait(false);
    }

    /// <summary>Subscribes to one or more channels.</summary>
    public Task SubscribeAsync(params string[] channels)
        => SubscribeAsync(channels, CancellationToken.None);

    /// <summary>Subscribes to one or more channels.</summary>
    public Task SubscribeAsync(string[] channels, CancellationToken ct)
        => ChangeSubscriptionAsync("SUBSCRIBE", channels, isPattern: false, subscribe: true, ct);

    /// <summary>Subscribes to one or more patterns.</summary>
    public Task PSubscribeAsync(params string[] patterns)
        => PSubscribeAsync(patterns, CancellationToken.None);

    /// <summary>Subscribes to one or more patterns.</summary>
    public Task PSubscribeAsync(string[] patterns, CancellationToken ct)
        => ChangeSubscriptionAsync("PSUBSCRIBE", patterns, isPattern: true, subscribe: true, ct);

    /// <summary>Unsubscribes from channels.</summary>
    public Task UnsubscribeAsync(params string[] channels)
        => UnsubscribeAsync(channels, CancellationToken.None);

    /// <summary>Unsubscribes from channels.</summary>
    public Task UnsubscribeAsync(string[] channels, CancellationToken ct)
        => ChangeSubscriptionAsync("UNSUBSCRIBE", channels, isPattern: false, subscribe: false, ct);

    /// <summary>Unsubscribes from patterns.</summary>
    public Task PUnsubscribeAsync(params string[] patterns)
        => PUnsubscribeAsync(patterns, CancellationToken.None);

    /// <summary>Unsubscribes from patterns.</summary>
    public Task PUnsubscribeAsync(string[] patterns, CancellationToken ct)
        => ChangeSubscriptionAsync("PUNSUBSCRIBE", patterns, isPattern: true, subscribe: false, ct);

    private async Task ChangeSubscriptionAsync(
        string commandName,
        string[] names,
        bool isPattern,
        bool subscribe,
        CancellationToken ct)
    {
        ThrowIfDisposed();
        if (names == null || names.Length == 0)
            throw new ArgumentException("At least one name is required", nameof(names));

        await EnsureConnectedAsync(ct).ConfigureAwait(false);

        var pending = new List<Task>(names.Length);
        var command = new string[names.Length + 1];
        command[0] = commandName;
        Array.Copy(names, 0, command, 1, names.Length);

        await _commandLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            foreach (var name in names)
                pending.Add(_state.RegisterPending(commandName, name).Task);

            await _connection!.WriteCommandAsync(command, ct).ConfigureAwait(false);
        }
        finally
        {
            _commandLock.Release();
        }

        await WaitForConfirmationsAsync(commandName, pending, ct).ConfigureAwait(false);
        _state.ApplyChange(names, isPattern, subscribe);
    }

    private async Task WaitForConfirmationsAsync(string commandName, List<Task> pending, CancellationToken ct)
    {
        using var timeout = new CancellationTokenSource(_settings.CommandTimeout);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, timeout.Token);

        try
        {
            var all = Task.WhenAll(pending);
            using (linked.Token.Register(() => { /* cancellation observed via WhenAny */ }))
            {
                var completed = await Task.WhenAny(all, Task.Delay(Timeout.Infinite, linked.Token))
                    .ConfigureAwait(false);
                if (completed != all)
                    throw new OperationCanceledException(linked.Token);
                await all.ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested && !ct.IsCancellationRequested)
        {
            throw new RedisTimeoutException($"Timed out waiting for {commandName} confirmation");
        }
    }

    private async Task EnsureConnectedAsync(CancellationToken ct)
    {
        if (_connection?.IsConnected == true && _listener?.IsRunning == true)
            return;

        await _commandLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_connection?.IsConnected == true && _listener?.IsRunning == true)
                return;

            await OpenConnectionAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _commandLock.Release();
        }
    }

    private async Task OpenConnectionAsync(CancellationToken ct)
    {
        if (_listener != null)
            await _listener.DisposeAsync().ConfigureAwait(false);

        _connection?.Dispose();
        _connection = new RedisConnection(_settings);
        await _connection.ConnectAsync(ct).ConfigureAwait(false);

        _listener = new PubSubListener(
            () => _connection,
            OnProtocolMessage,
            ex => _reconnector.NotifyFailure(ex, () => _disposed));
        _listener.Start();
    }

    private async Task ReconnectAndResubscribeAsync(CancellationToken ct)
    {
        await _commandLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await OpenConnectionAsync(ct).ConfigureAwait(false);

            var (channels, patterns) = _state.SnapshotAll();
            if (channels.Length > 0)
            {
                var cmd = new string[channels.Length + 1];
                cmd[0] = "SUBSCRIBE";
                Array.Copy(channels, 0, cmd, 1, channels.Length);
                await _connection!.WriteCommandAsync(cmd, ct).ConfigureAwait(false);
            }

            if (patterns.Length > 0)
            {
                var cmd = new string[patterns.Length + 1];
                cmd[0] = "PSUBSCRIBE";
                Array.Copy(patterns, 0, cmd, 1, patterns.Length);
                await _connection!.WriteCommandAsync(cmd, ct).ConfigureAwait(false);
            }
        }
        finally
        {
            _commandLock.Release();
        }
    }

    private void OnProtocolMessage(PubSubMessage message)
    {
        switch (message.Kind)
        {
            case PubSubMessageKind.Message when message.Channel != null && message.Payload != null:
                MessageReceived?.Invoke(this, new RedisMessageEventArgs(message.Channel, message.Payload));
                break;

            case PubSubMessageKind.PatternMessage when message.Channel != null && message.Payload != null:
                MessageReceived?.Invoke(this,
                    new RedisMessageEventArgs(message.Channel, message.Payload, message.Pattern));
                break;

            case PubSubMessageKind.Subscribe:
                _state.CompletePending("SUBSCRIBE", message.Channel);
                break;
            case PubSubMessageKind.Unsubscribe:
                _state.CompletePending("UNSUBSCRIBE", message.Channel);
                break;
            case PubSubMessageKind.PSubscribe:
                _state.CompletePending("PSUBSCRIBE", message.Pattern);
                break;
            case PubSubMessageKind.PUnsubscribe:
                _state.CompletePending("PUNSUBSCRIBE", message.Pattern);
                break;
        }
    }

    private void ThrowIfDisposed()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisSubscriber));
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        try
        {
            if (_connection?.IsConnected == true)
            {
                _state.Clear();
                try
                {
                    await _connection.WriteCommandAsync(new[] { "UNSUBSCRIBE" }).ConfigureAwait(false);
                    await _connection.WriteCommandAsync(new[] { "PUNSUBSCRIBE" }).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    var diagnostics = _settings.Diagnostics ?? NullRedisDiagnostics.Instance;
                    DiagnosticsGuard.OnError(diagnostics, "pubsub.dispose", ex);
                }
            }
        }
        finally
        {
            if (_listener != null)
                await _listener.DisposeAsync().ConfigureAwait(false);

            _connection?.Dispose();
            _commandLock.Dispose();
        }
    }
}
