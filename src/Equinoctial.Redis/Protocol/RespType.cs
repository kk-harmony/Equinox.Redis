namespace Equinoctial.Redis.Protocol;

/// <summary>
/// Represents the different types in the Redis Serialization Protocol (RESP2 / RESP3).
/// </summary>
public enum RespType : byte
{
    /// <summary>Null value (RESP2 $-1/*-1 or RESP3 _)</summary>
    Null = 0,

    /// <summary>Simple string response (prefix: +)</summary>
    SimpleString = (byte)'+',

    /// <summary>Error response (prefix: -)</summary>
    Error = (byte)'-',

    /// <summary>Integer response (prefix: :)</summary>
    Integer = (byte)':',

    /// <summary>Bulk string response (prefix: $)</summary>
    BulkString = (byte)'$',

    /// <summary>Array response (prefix: *)</summary>
    Array = (byte)'*',

    /// <summary>Boolean response (RESP3 prefix: #)</summary>
    Boolean = (byte)'#',

    /// <summary>Double response (RESP3 prefix: ,)</summary>
    Double = (byte)',',

    /// <summary>Big number response (RESP3 prefix: ()</summary>
    BigNumber = (byte)'(',

    /// <summary>Blob error response (RESP3 prefix: !)</summary>
    BlobError = (byte)'!',

    /// <summary>Verbatim string response (RESP3 prefix: =)</summary>
    VerbatimString = (byte)'=',

    /// <summary>Map response (RESP3 prefix: %)</summary>
    Map = (byte)'%',

    /// <summary>Set response (RESP3 prefix: ~)</summary>
    Set = (byte)'~',

    /// <summary>Push response (RESP3 prefix: >)</summary>
    Push = (byte)'>'
}
