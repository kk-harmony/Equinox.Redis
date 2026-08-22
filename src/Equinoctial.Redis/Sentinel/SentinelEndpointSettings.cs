using Equinoctial.Redis.Connection;

namespace Equinoctial.Redis.Sentinel;

/// <summary>
/// Builds connection settings for Sentinel endpoints, preserving auth/TLS from the base settings.
/// </summary>
public static class SentinelEndpointSettings
{
    /// <summary>
    /// Creates standalone endpoint settings cloned from <paramref name="baseSettings"/>.
    /// </summary>
    public static ConnectionSettings Create(ConnectionSettings baseSettings, string host, int port)
    {
        var settings = baseSettings.ForEndpoint(host, port);
        settings.Mode = RedisConnectionMode.Standalone;
        settings.Database = 0;
        settings.Endpoints.Clear();
        settings.SentinelMasterName = null;
        return settings;
    }
}
