using System;
using System.Threading;

namespace Equinoctial.Redis.Connection;

/// <summary>
/// Builds an I/O cancellation token for command/pool waits without allocating a linked
/// <see cref="CancellationTokenSource"/> when the caller token cannot be canceled.
/// </summary>
internal readonly struct CommandIoTimeout : IDisposable
{
    private readonly CancellationTokenSource? _timeoutCts;
    private readonly CancellationTokenSource? _linkedCts;

    private CommandIoTimeout(
        CancellationTokenSource? timeoutCts,
        CancellationTokenSource? linkedCts,
        CancellationToken token)
    {
        _timeoutCts = timeoutCts;
        _linkedCts = linkedCts;
        Token = token;
    }

    /// <summary>Token to pass to I/O operations.</summary>
    public CancellationToken Token { get; }

    /// <summary>
    /// True when the timeout CTS fired and the caller token did not (command/pool timeout).
    /// </summary>
    public bool IsTimeout(CancellationToken callerToken)
        => _timeoutCts?.IsCancellationRequested == true && !callerToken.IsCancellationRequested;

    /// <summary>Creates a timeout scope from a <see cref="CommandTimeoutPolicy.Resolution"/>.</summary>
    public static CommandIoTimeout Create(CommandTimeoutPolicy.Resolution policy, CancellationToken ct)
    {
        if (!policy.ApplyTimeout)
            return new CommandIoTimeout(null, null, ct);

        return ForTimeout(policy.Timeout, ct);
    }

    /// <summary>Creates a timeout scope for a fixed duration (e.g. pool borrow wait).</summary>
    public static CommandIoTimeout ForTimeout(TimeSpan timeout, CancellationToken ct)
    {
        var timeoutCts = new CancellationTokenSource(timeout);
        if (!ct.CanBeCanceled)
            return new CommandIoTimeout(timeoutCts, null, timeoutCts.Token);

        var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, timeoutCts.Token);
        return new CommandIoTimeout(timeoutCts, linkedCts, linkedCts.Token);
    }

    public void Dispose()
    {
        _linkedCts?.Dispose();
        _timeoutCts?.Dispose();
    }
}
