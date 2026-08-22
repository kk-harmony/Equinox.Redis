using System;

namespace Equinoctial.Redis;

/// <summary>
/// The base exception for all Redis-related errors.
/// </summary>
public class RedisException : Exception
{
    /// <summary>
    /// Initializes a new instance of the <see cref="RedisException"/> class.
    /// </summary>
    public RedisException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisException"/> class with a message.
    /// </summary>
    public RedisException(string message) : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisException"/> class with a message and inner exception.
    /// </summary>
    public RedisException(string message, Exception innerException) : base(message, innerException)
    {
    }
}

/// <summary>
/// Exception thrown when there is a protocol-level error in Redis communication.
/// </summary>
public class RedisProtocolException : RedisException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="RedisProtocolException"/> class.
    /// </summary>
    public RedisProtocolException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisProtocolException"/> class with a message.
    /// </summary>
    public RedisProtocolException(string message) : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisProtocolException"/> class with a message and inner exception.
    /// </summary>
    public RedisProtocolException(string message, Exception innerException) : base(message, innerException)
    {
    }
}

/// <summary>
/// Exception thrown when there is a connection-level error.
/// </summary>
public class RedisConnectionException : RedisException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="RedisConnectionException"/> class.
    /// </summary>
    public RedisConnectionException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisConnectionException"/> class with a message.
    /// </summary>
    public RedisConnectionException(string message) : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisConnectionException"/> class with a message and inner exception.
    /// </summary>
    public RedisConnectionException(string message, Exception innerException) : base(message, innerException)
    {
    }
}

/// <summary>
/// Exception thrown when a command times out.
/// </summary>
public class RedisTimeoutException : RedisException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="RedisTimeoutException"/> class.
    /// </summary>
    public RedisTimeoutException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisTimeoutException"/> class with a message.
    /// </summary>
    public RedisTimeoutException(string message) : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisTimeoutException"/> class with a message and inner exception.
    /// </summary>
    public RedisTimeoutException(string message, Exception innerException) : base(message, innerException)
    {
    }
}
