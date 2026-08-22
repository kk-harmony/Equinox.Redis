using System;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Handles reconnect and resubscribe for a pub/sub subscriber.
/// </summary>
internal sealed class PubSubReconnector
{
    private readonly ConnectionSettings _settings;
    private readonly Func<CancellationToken, Task> _reconnectAsync;
    private readonly Action<Exception>? _onError;
    private int _gate;

    public PubSubReconnector(
        ConnectionSettings settings,
        Func<CancellationToken, Task> reconnectAsync,
        Action<Exception>? onError = null)
    {
        _settings = settings;
        _reconnectAsync = reconnectAsync;
        _onError = onError;
    }

    public void NotifyFailure(Exception ex, Func<bool> isDisposed)
    {
        if (isDisposed()) return;
        _onError?.Invoke(ex);
        _ = TryReconnectAsync(isDisposed);
    }

    private async Task TryReconnectAsync(Func<bool> isDisposed)
    {
        if (Interlocked.CompareExchange(ref _gate, 1, 0) != 0)
            return;

        try
        {
            if (isDisposed() || !_settings.AutoReconnect)
                return;

            var max = Math.Max(1, _settings.MaxReconnectAttempts);
            for (var attempt = 1; attempt <= max; attempt++)
            {
                if (isDisposed()) return;

                try
                {
                    await ReconnectBackoff.WaitAsync(attempt).ConfigureAwait(false);
                    await _reconnectAsync(CancellationToken.None).ConfigureAwait(false);
                    return;
                }
                catch
                {
                    // continue retrying
                }
            }
        }
        finally
        {
            Interlocked.Exchange(ref _gate, 0);
        }
    }
}
