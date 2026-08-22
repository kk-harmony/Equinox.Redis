using System;

namespace Equinoctial.Redis.Diagnostics;

/// <summary>
/// Optional hooks for production observability (no logging package dependency).
/// </summary>
public interface IRedisDiagnostics
{
    /// <summary>Called on cluster MOVED/ASK redirects.</summary>
    void OnRedirect(string type, int slot, string endpoint);

    /// <summary>Called when a connection is recreated after failure.</summary>
    void OnReconnect(string endpoint, int attempt);

    /// <summary>Called when Sentinel reports a master switch.</summary>
    void OnFailover(string masterName, string? newEndpoint);

    /// <summary>Called when waiting for a pooled connection times out.</summary>
    void OnPoolTimeout(string endpoint);

    /// <summary>Called for notable errors (best-effort; must not throw).</summary>
    void OnError(string context, Exception exception);
}

/// <summary>No-op diagnostics.</summary>
public sealed class NullRedisDiagnostics : IRedisDiagnostics
{
    /// <summary>Shared instance.</summary>
    public static readonly NullRedisDiagnostics Instance = new();

    private NullRedisDiagnostics() { }

    /// <inheritdoc />
    public void OnRedirect(string type, int slot, string endpoint) { }

    /// <inheritdoc />
    public void OnReconnect(string endpoint, int attempt) { }

    /// <inheritdoc />
    public void OnFailover(string masterName, string? newEndpoint) { }

    /// <inheritdoc />
    public void OnPoolTimeout(string endpoint) { }

    /// <inheritdoc />
    public void OnError(string context, Exception exception) { }
}
