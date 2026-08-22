using System;
using System.Threading;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Connection;

/// <summary>
/// Shared exponential backoff with jitter for reconnection attempts.
/// </summary>
internal static class ReconnectBackoff
{
    private static readonly TimeSpan[] Delays =
    {
        TimeSpan.FromMilliseconds(100),
        TimeSpan.FromMilliseconds(250),
        TimeSpan.FromMilliseconds(500),
        TimeSpan.FromSeconds(1),
        TimeSpan.FromSeconds(2),
        TimeSpan.FromSeconds(5),
        TimeSpan.FromSeconds(10)
    };

    private static readonly Random Random = new();
    private static readonly object Sync = new();

    /// <summary>
    /// Gets a backoff delay for the given 1-based attempt number.
    /// </summary>
    public static TimeSpan GetDelay(int attempt)
    {
        var index = Math.Min(Math.Max(attempt - 1, 0), Delays.Length - 1);
        var baseDelay = Delays[index];

        int jitterMs;
        lock (Sync)
        {
            jitterMs = Random.Next(0, 100);
        }

        return baseDelay + TimeSpan.FromMilliseconds(jitterMs);
    }

    /// <summary>
    /// Waits using exponential backoff for the given 1-based attempt number.
    /// </summary>
    public static Task WaitAsync(int attempt, CancellationToken ct = default)
        => Task.Delay(GetDelay(attempt), ct);
}
