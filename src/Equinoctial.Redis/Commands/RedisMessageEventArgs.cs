using System;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Event arguments for Pub/Sub messages.
/// </summary>
public sealed class RedisMessageEventArgs : EventArgs
{
    /// <summary>Gets the channel the message was received on.</summary>
    public string Channel { get; }

    /// <summary>Gets the message content.</summary>
    public string Message { get; }

    /// <summary>Gets the matched pattern for pattern subscriptions; otherwise null.</summary>
    public string? Pattern { get; }

    /// <summary>Gets whether this message matched a pattern subscription.</summary>
    public bool IsPatternMessage => Pattern != null;

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisMessageEventArgs"/> class.
    /// </summary>
    public RedisMessageEventArgs(string channel, string message, string? pattern = null)
    {
        Channel = channel ?? throw new ArgumentNullException(nameof(channel));
        Message = message ?? throw new ArgumentNullException(nameof(message));
        Pattern = pattern;
    }
}
