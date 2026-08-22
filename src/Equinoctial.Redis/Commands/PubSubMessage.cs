namespace Equinoctial.Redis.Commands;

/// <summary>
/// Kind of pub/sub protocol message received from Redis.
/// </summary>
public enum PubSubMessageKind
{
    /// <summary>Channel message: ["message", channel, payload]</summary>
    Message,

    /// <summary>Pattern message: ["pmessage", pattern, channel, payload]</summary>
    PatternMessage,

    /// <summary>Subscribe confirmation.</summary>
    Subscribe,

    /// <summary>Unsubscribe confirmation.</summary>
    Unsubscribe,

    /// <summary>Pattern subscribe confirmation.</summary>
    PSubscribe,

    /// <summary>Pattern unsubscribe confirmation.</summary>
    PUnsubscribe
}

/// <summary>
/// A parsed Redis pub/sub protocol message.
/// </summary>
public sealed class PubSubMessage
{
    /// <summary>Gets the message kind.</summary>
    public PubSubMessageKind Kind { get; }

    /// <summary>Gets the channel name, when applicable.</summary>
    public string? Channel { get; }

    /// <summary>Gets the pattern, when applicable.</summary>
    public string? Pattern { get; }

    /// <summary>Gets the message payload, when applicable.</summary>
    public string? Payload { get; }

    /// <summary>Gets the active subscription count from confirmations.</summary>
    public long SubscriptionCount { get; }

    /// <summary>
    /// Creates a new pub/sub message.
    /// </summary>
    public PubSubMessage(
        PubSubMessageKind kind,
        string? channel = null,
        string? pattern = null,
        string? payload = null,
        long subscriptionCount = 0)
    {
        Kind = kind;
        Channel = channel;
        Pattern = pattern;
        Payload = payload;
        SubscriptionCount = subscriptionCount;
    }
}
