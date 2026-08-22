using System;

namespace Equinoctial.Redis.Diagnostics;

/// <summary>
/// Invokes diagnostics callbacks without letting user exceptions break Redis I/O paths.
/// </summary>
internal static class DiagnosticsGuard
{
    public static void OnRedirect(IRedisDiagnostics diagnostics, string type, int slot, string endpoint)
        => Safe(diagnostics, d => d.OnRedirect(type, slot, endpoint));

    public static void OnReconnect(IRedisDiagnostics diagnostics, string endpoint, int attempt)
        => Safe(diagnostics, d => d.OnReconnect(endpoint, attempt));

    public static void OnFailover(IRedisDiagnostics diagnostics, string masterName, string? newEndpoint)
        => Safe(diagnostics, d => d.OnFailover(masterName, newEndpoint));

    public static void OnPoolTimeout(IRedisDiagnostics diagnostics, string endpoint)
        => Safe(diagnostics, d => d.OnPoolTimeout(endpoint));

    public static void OnError(IRedisDiagnostics diagnostics, string context, Exception exception)
    {
        try
        {
            diagnostics.OnError(context, exception);
        }
        catch
        {
            // Never throw from diagnostics.
        }
    }

    private static void Safe(IRedisDiagnostics diagnostics, Action<IRedisDiagnostics> action)
    {
        try
        {
            action(diagnostics);
        }
        catch (Exception ex)
        {
            OnError(diagnostics, "diagnostics", ex);
        }
    }
}
