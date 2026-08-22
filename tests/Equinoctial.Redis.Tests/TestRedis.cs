using System;

namespace Equinoctial.Redis.Tests;

/// <summary>
/// Shared Redis endpoints for E2E tests. Override with REDIS_PORT (default 6380).
/// </summary>
internal static class TestRedis
{
    public static int Port { get; } =
        int.TryParse(Environment.GetEnvironmentVariable("REDIS_PORT"), out var p) && p > 0
            ? p
            : 6380;

    public static string HostPort => $"localhost:{Port}";

    public static string ConnectionString(string? extras = null)
        => string.IsNullOrEmpty(extras)
            ? $"host=localhost;port={Port}"
            : $"host=localhost;port={Port};{extras}";
}
