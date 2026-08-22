using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Parses Redis pub/sub RESP arrays into <see cref="PubSubMessage"/> values.
/// </summary>
public static class PubSubMessageParser
{
    /// <summary>
    /// Attempts to parse a RESP value as a pub/sub message.
    /// </summary>
    public static bool TryParse(RespValue value, out PubSubMessage? message)
    {
        message = null;
        var array = value.AsArray();
        if (array == null || array.Length < 2)
            return false;

        var type = array[0].AsString();
        if (type == null)
            return false;

        switch (type.ToLowerInvariant())
        {
            case "message" when array.Length >= 3:
                message = new PubSubMessage(
                    PubSubMessageKind.Message,
                    channel: array[1].AsString(),
                    payload: array[2].AsString());
                return true;

            case "pmessage" when array.Length >= 4:
                message = new PubSubMessage(
                    PubSubMessageKind.PatternMessage,
                    channel: array[2].AsString(),
                    pattern: array[1].AsString(),
                    payload: array[3].AsString());
                return true;

            case "subscribe" when array.Length >= 3:
                message = new PubSubMessage(
                    PubSubMessageKind.Subscribe,
                    channel: array[1].AsString(),
                    subscriptionCount: array[2].AsInteger() ?? 0);
                return true;

            case "unsubscribe" when array.Length >= 3:
                message = new PubSubMessage(
                    PubSubMessageKind.Unsubscribe,
                    channel: array[1].AsString(),
                    subscriptionCount: array[2].AsInteger() ?? 0);
                return true;

            case "psubscribe" when array.Length >= 3:
                message = new PubSubMessage(
                    PubSubMessageKind.PSubscribe,
                    pattern: array[1].AsString(),
                    subscriptionCount: array[2].AsInteger() ?? 0);
                return true;

            case "punsubscribe" when array.Length >= 3:
                message = new PubSubMessage(
                    PubSubMessageKind.PUnsubscribe,
                    pattern: array[1].AsString(),
                    subscriptionCount: array[2].AsInteger() ?? 0);
                return true;

            default:
                return false;
        }
    }
}
