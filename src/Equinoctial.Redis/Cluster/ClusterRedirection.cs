using System;
using Equinoctial.Redis.Protocol;

namespace Equinoctial.Redis.Cluster;

/// <summary>
/// Parses MOVED/ASK redirection errors from Redis Cluster.
/// </summary>
public static class ClusterRedirection
{
    public enum Type
    {
        Moved,
        Ask
    }

    public readonly struct Info
    {
        public Info(Type type, int slot, string host, int port)
        {
            RedirectionType = type;
            Slot = slot;
            Host = host;
            Port = port;
        }

        public Type RedirectionType { get; }
        public int Slot { get; }
        public string Host { get; }
        public int Port { get; }

        public string Endpoint => $"{Host}:{Port}";
    }

    /// <summary>
    /// Attempts to parse a redirection from a RESP error value.
    /// </summary>
    public static bool TryParse(RespValue value, out Info redirection)
    {
        redirection = default;
        if (!value.IsError)
            return false;

        return TryParseMessage(value.GetErrorMessage(), out redirection);
    }

    /// <summary>
    /// Attempts to parse a redirection from an exception message.
    /// </summary>
    public static bool TryParse(RedisException ex, out Info redirection)
        => TryParseMessage(ex.Message, out redirection);

    private static bool TryParseMessage(string? message, out Info redirection)
    {
        redirection = default;
        if (string.IsNullOrEmpty(message))
            return false;

        if (message.StartsWith("MOVED ", StringComparison.OrdinalIgnoreCase))
        {
            if (TryParseEndpoint(message.Substring(6), out var slot, out var host, out var port))
            {
                redirection = new Info(Type.Moved, slot, host, port);
                return true;
            }
        }
        else if (message.StartsWith("ASK ", StringComparison.OrdinalIgnoreCase))
        {
            if (TryParseEndpoint(message.Substring(4), out var slot, out var host, out var port))
            {
                redirection = new Info(Type.Ask, slot, host, port);
                return true;
            }
        }

        return false;
    }

    private static bool TryParseEndpoint(string message, out int slot, out string host, out int port)
    {
        slot = 0;
        host = "";
        port = 0;

        var parts = message.Split(' ');
        if (parts.Length < 2 || !int.TryParse(parts[0], out slot))
            return false;

        var endpoint = parts[1];
        var colonIndex = endpoint.LastIndexOf(':');
        if (colonIndex < 0)
            return false;

        host = endpoint.Substring(0, colonIndex);
        return int.TryParse(endpoint.Substring(colonIndex + 1), out port);
    }
}
