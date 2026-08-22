namespace Equinoctial.Redis.Connection;

/// <summary>
/// Specifies the Redis connection mode.
/// </summary>
public enum RedisConnectionMode
{
    /// <summary>Single server standalone mode.</summary>
    Standalone,

    /// <summary>Redis Cluster mode with automatic slot routing.</summary>
    Cluster,

    /// <summary>Redis Sentinel mode for high availability.</summary>
    Sentinel
}
