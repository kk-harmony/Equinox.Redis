using System;
using System.Net.Sockets;

namespace Equinoctial.Redis.Connection;

/// <summary>
/// Parses Redis connection strings into <see cref="ConnectionSettings"/>.
/// </summary>
internal static class ConnectionSettingsParser
{
    public static ConnectionSettings Parse(string connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
            throw new ArgumentException("Connection string cannot be empty", nameof(connectionString));

        if (connectionString.StartsWith("cluster://", StringComparison.OrdinalIgnoreCase))
            return ParseCluster(connectionString);

        if (connectionString.StartsWith("sentinel://", StringComparison.OrdinalIgnoreCase))
            return ParseSentinel(connectionString);

        if (!connectionString.Contains("="))
            return ParseSimple(connectionString);

        return ParseKeyValue(connectionString);
    }

    private static ConnectionSettings ParseSimple(string connectionString)
    {
        var (host, port) = ParseEndpoint(connectionString);
        return new ConnectionSettings { Host = host, Port = port };
    }

    private static ConnectionSettings ParseCluster(string connectionString)
    {
        var settings = new ConnectionSettings { Mode = RedisConnectionMode.Cluster };
        var endpointsPart = connectionString.Substring("cluster://".Length);
        var queryIndex = endpointsPart.IndexOf('?');
        var endpoints = queryIndex >= 0 ? endpointsPart.Substring(0, queryIndex) : endpointsPart;

        foreach (var endpoint in endpoints.Split(','))
        {
            if (string.IsNullOrWhiteSpace(endpoint))
                continue;

            settings.Endpoints.Add(ParseEndpoint(endpoint.Trim()));
        }

        if (settings.Endpoints.Count > 0)
        {
            settings.Host = settings.Endpoints[0].Host;
            settings.Port = settings.Endpoints[0].Port;
        }

        return settings;
    }

    private static ConnectionSettings ParseSentinel(string connectionString)
    {
        var settings = new ConnectionSettings { Mode = RedisConnectionMode.Sentinel };
        var rest = connectionString.Substring("sentinel://".Length);

        var pathIndex = rest.LastIndexOf('/');
        if (pathIndex >= 0)
        {
            settings.SentinelMasterName = rest.Substring(pathIndex + 1);
            rest = rest.Substring(0, pathIndex);
        }

        var queryIndex = rest.IndexOf('?');
        var endpoints = queryIndex >= 0 ? rest.Substring(0, queryIndex) : rest;

        foreach (var endpoint in endpoints.Split(','))
        {
            if (string.IsNullOrWhiteSpace(endpoint))
                continue;

            settings.Endpoints.Add(ParseEndpoint(endpoint.Trim(), 26379));
        }

        return settings;
    }

    private static ConnectionSettings ParseKeyValue(string connectionString)
    {
        var settings = new ConnectionSettings();

        foreach (var part in connectionString.Split(';'))
        {
            if (string.IsNullOrWhiteSpace(part))
                continue;

            var separatorIndex = part.IndexOf('=');
            if (separatorIndex < 0)
                continue;

            var key = part.Substring(0, separatorIndex).Trim().ToLowerInvariant();
            var value = part.Substring(separatorIndex + 1).Trim();
            ApplyKeyValue(settings, key, value);
        }

        return settings;
    }

    private static void ApplyKeyValue(ConnectionSettings settings, string key, string value)
    {
        switch (key)
        {
            case "host":
            case "server":
            case "hostname":
                settings.Host = value;
                break;
            case "port":
                settings.Port = int.Parse(value);
                break;
            case "password":
            case "pwd":
                settings.Password = value;
                break;
            case "username":
            case "user":
                settings.Username = value;
                break;
            case "database":
            case "db":
                settings.Database = int.Parse(value);
                break;
            case "maxpoolsize":
            case "max":
                settings.MaxPoolSize = int.Parse(value);
                break;
            case "minpoolsize":
            case "min":
                settings.MinPoolSize = int.Parse(value);
                break;
            case "clustermaxpoolsize":
                settings.ClusterMaxPoolSize = int.Parse(value);
                break;
            case "idleconnectiontimeout":
                settings.IdleConnectionTimeout = TimeSpan.FromMilliseconds(int.Parse(value));
                break;
            case "connecttimeout":
            case "timeout":
                settings.ConnectTimeout = TimeSpan.FromMilliseconds(int.Parse(value));
                break;
            case "commandtimeout":
                settings.CommandTimeout = TimeSpan.FromMilliseconds(int.Parse(value));
                break;
            case "ssl":
            case "tls":
                settings.UseSsl = bool.Parse(value);
                break;
            case "sslhost":
                settings.SslHost = value;
                break;
            case "clientname":
            case "name":
                settings.ClientName = value;
                break;
            case "autoreconnect":
                settings.AutoReconnect = bool.Parse(value);
                break;
            case "ipv6":
                if (bool.Parse(value))
                    settings.AddressFamily = AddressFamily.InterNetworkV6;
                break;
            case "addressfamily":
                settings.AddressFamily = (AddressFamily)Enum.Parse(typeof(AddressFamily), value, true);
                break;
            case "protocol":
                settings.PreferredProtocol = ParseProtocol(value);
                break;
            case "enablemultiplexing":
            case "multiplexing":
                settings.EnableMultiplexing = bool.Parse(value);
                break;
            case "multiplexconnectioncount":
            case "multiplexconnections":
                settings.MultiplexConnectionCount = int.Parse(value);
                break;
        }
    }

    private static RespProtocol ParseProtocol(string value)
    {
        return value.Trim().ToLowerInvariant() switch
        {
            "2" or "resp2" => RespProtocol.Resp2,
            "3" or "resp3" => RespProtocol.Resp3,
            "auto" => RespProtocol.Auto,
            _ => throw new ArgumentException($"Unknown protocol: {value}")
        };
    }

    internal static (string Host, int Port) ParseEndpoint(string endpoint, int defaultPort = 6379)
    {
        if (endpoint.StartsWith("["))
        {
            var closeBracket = endpoint.IndexOf(']');
            if (closeBracket < 0)
                throw new ArgumentException($"Invalid IPv6 endpoint: {endpoint}");

            var host = endpoint.Substring(1, closeBracket - 1);
            var port = defaultPort;

            if (endpoint.Length > closeBracket + 1 && endpoint[closeBracket + 1] == ':')
                port = int.Parse(endpoint.Substring(closeBracket + 2));

            return (host, port);
        }

        var colonIndex = endpoint.LastIndexOf(':');
        if (colonIndex >= 0 && endpoint.IndexOf("::", StringComparison.Ordinal) < 0)
            return (endpoint.Substring(0, colonIndex), int.Parse(endpoint.Substring(colonIndex + 1)));

        return (endpoint, defaultPort);
    }
}
