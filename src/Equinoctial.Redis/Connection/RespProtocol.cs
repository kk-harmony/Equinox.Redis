namespace Equinoctial.Redis.Connection;

/// <summary>
/// Preferred Redis Serialization Protocol version.
/// </summary>
public enum RespProtocol
{
    /// <summary>Try RESP3 first, fall back to RESP2 automatically.</summary>
    Auto = 0,

    /// <summary>Use RESP2 only (skip HELLO).</summary>
    Resp2 = 2,

    /// <summary>Require RESP3; fail if the server does not support it.</summary>
    Resp3 = 3
}
