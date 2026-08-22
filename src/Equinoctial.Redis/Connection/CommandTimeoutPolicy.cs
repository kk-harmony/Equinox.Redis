using System;

namespace Equinoctial.Redis.Connection;

/// <summary>
/// Resolves per-command I/O timeout, accounting for Redis blocking commands.
/// </summary>
internal static class CommandTimeoutPolicy
{
    public readonly struct Resolution
    {
        public Resolution(bool applyTimeout, TimeSpan timeout)
        {
            ApplyTimeout = applyTimeout;
            Timeout = timeout;
        }

        /// <summary>When false, only the caller CancellationToken should cancel I/O.</summary>
        public bool ApplyTimeout { get; }

        public TimeSpan Timeout { get; }
    }

    /// <summary>
    /// Returns true when the command may block the Redis connection (must use exclusive socket).
    /// </summary>
    public static bool IsBlocking(string[] command)
    {
        if (command == null || command.Length == 0)
            return false;

        return IsBlockingName(command[0], command);
    }

    /// <summary>
    /// Returns true when the command must run on an exclusive connection (blocking or connection-local state).
    /// </summary>
    public static bool NeedsExclusive(string[] command)
    {
        if (command == null || command.Length == 0)
            return false;

        var name = command[0];
        if (IsBlockingName(name, command))
            return true;

        return Eq(name, "SELECT")
               || Eq(name, "AUTH")
               || Eq(name, "HELLO")
               || Eq(name, "RESET")
               || Eq(name, "ASKING")
               || Eq(name, "READONLY")
               || Eq(name, "READWRITE")
               || Eq(name, "MULTI")
               || Eq(name, "EXEC")
               || Eq(name, "DISCARD")
               || Eq(name, "WATCH")
               || Eq(name, "UNWATCH")
               || Eq(name, "CLIENT")
               || Eq(name, "SUBSCRIBE")
               || Eq(name, "PSUBSCRIBE")
               || Eq(name, "UNSUBSCRIBE")
               || Eq(name, "PUNSUBSCRIBE");
    }

    private static bool IsBlockingName(string name, string[] command)
    {
        if (Eq(name, "BLPOP") || Eq(name, "BRPOP") || Eq(name, "BZPOPMIN") || Eq(name, "BZPOPMAX")
            || Eq(name, "BRPOPLPUSH") || Eq(name, "BLMOVE"))
            return true;

        if (Eq(name, "XREAD") || Eq(name, "XREADGROUP"))
            return HasBlockOption(command);

        return false;
    }

    private static bool HasBlockOption(string[] command)
    {
        for (var i = 1; i < command.Length - 1; i++)
        {
            if (Eq(command[i], "BLOCK"))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Resolves timeout for a single command.
    /// </summary>
    public static Resolution Resolve(string[] command, TimeSpan commandTimeout)
    {
        if (command == null || command.Length == 0)
            return new Resolution(true, commandTimeout);

        if (!TryGetRedisBlockTimeout(command, out var blockTimeout))
            return new Resolution(true, commandTimeout);

        // Redis block timeout 0 = wait forever
        if (blockTimeout <= TimeSpan.Zero)
            return new Resolution(false, TimeSpan.Zero);

        var padded = blockTimeout + TimeSpan.FromSeconds(1);
        var effective = commandTimeout > padded ? commandTimeout : padded;
        return new Resolution(true, effective);
    }

    /// <summary>
    /// For pipelines, use the strictest applied timeout across commands (max duration),
    /// or disable timeout if any command blocks forever.
    /// </summary>
    public static Resolution ResolvePipeline(System.Collections.Generic.IReadOnlyList<string[]> commands, TimeSpan commandTimeout)
    {
        if (commands == null || commands.Count == 0)
            return new Resolution(true, commandTimeout);

        var max = commandTimeout;
        foreach (var command in commands)
        {
            var r = Resolve(command, commandTimeout);
            if (!r.ApplyTimeout)
                return r;
            if (r.Timeout > max)
                max = r.Timeout;
        }

        return new Resolution(true, max);
    }

    private static bool TryGetRedisBlockTimeout(string[] command, out TimeSpan blockTimeout)
    {
        blockTimeout = default;
        var name = command[0];

        if (Eq(name, "BLPOP") || Eq(name, "BRPOP") || Eq(name, "BZPOPMIN") || Eq(name, "BZPOPMAX"))
        {
            if (command.Length < 3)
                return false;
            return TryParseSeconds(command[command.Length - 1], out blockTimeout);
        }

        if (Eq(name, "BRPOPLPUSH") || Eq(name, "BLMOVE"))
        {
            if (command.Length < 4)
                return false;
            return TryParseSeconds(command[command.Length - 1], out blockTimeout);
        }

        if (Eq(name, "XREAD") || Eq(name, "XREADGROUP"))
        {
            for (var i = 1; i < command.Length - 1; i++)
            {
                if (Eq(command[i], "BLOCK") &&
                    TryParseMilliseconds(command[i + 1], out blockTimeout))
                    return true;
            }

            return false;
        }

        return false;
    }

    private static bool Eq(string? a, string b)
        => string.Equals(a, b, StringComparison.OrdinalIgnoreCase);

    private static bool TryParseSeconds(string value, out TimeSpan timeout)
    {
        timeout = default;
        if (!double.TryParse(value, System.Globalization.NumberStyles.Float,
                System.Globalization.CultureInfo.InvariantCulture, out var seconds))
            return false;

        timeout = TimeSpan.FromSeconds(seconds);
        return true;
    }

    private static bool TryParseMilliseconds(string value, out TimeSpan timeout)
    {
        timeout = default;
        if (!long.TryParse(value, System.Globalization.NumberStyles.Integer,
                System.Globalization.CultureInfo.InvariantCulture, out var ms))
            return false;

        timeout = TimeSpan.FromMilliseconds(ms);
        return true;
    }
}
