using System;
using System.Collections.Generic;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;
using Equinoctial.Redis.Diagnostics;

namespace Equinoctial.Redis.Connection;

/// <summary>
/// Configuration settings for Redis connections.
/// </summary>
public sealed class ConnectionSettings
{
    /// <summary>Gets or sets the connection mode.</summary>
    public RedisConnectionMode Mode { get; set; } = RedisConnectionMode.Standalone;

    /// <summary>Gets or sets the Redis server host.</summary>
    public string Host { get; set; } = "localhost";

    /// <summary>Gets or sets the Redis server port.</summary>
    public int Port { get; set; } = 6379;

    /// <summary>Gets or sets multiple endpoints for cluster/sentinel modes.</summary>
    public List<(string Host, int Port)> Endpoints { get; set; } = new();

    /// <summary>Gets or sets the sentinel master name (for Sentinel mode).</summary>
    public string? SentinelMasterName { get; set; }

    /// <summary>Gets or sets the preferred address family (IPv4, IPv6, or Unspecified for auto).</summary>
    public AddressFamily AddressFamily { get; set; } = AddressFamily.Unspecified;

    /// <summary>
    /// Address translation map for cluster mode.
    /// Key: internal address (e.g. "172.30.0.11:17000"), Value: external (e.g. "127.0.0.1:17000").
    /// </summary>
    public Dictionary<string, string> AddressMap { get; set; } = new();

    /// <summary>Gets or sets the password for authentication.</summary>
    public string? Password { get; set; }

    /// <summary>Gets or sets the username for authentication (Redis 6.0+).</summary>
    public string? Username { get; set; }

    /// <summary>Gets or sets the database index to select.</summary>
    public int Database { get; set; }

    /// <summary>Gets or sets the maximum number of connections in the pool.</summary>
    public int MaxPoolSize { get; set; } = 10;

    /// <summary>Gets or sets the minimum number of connections in the pool.</summary>
    public int MinPoolSize { get; set; } = 1;

    /// <summary>
    /// Maximum connections per cluster node pool. Standalone/sentinel continue to use <see cref="MaxPoolSize"/>.
    /// </summary>
    public int ClusterMaxPoolSize { get; set; } = 4;

    /// <summary>
    /// Idle pooled connections above <see cref="MinPoolSize"/> are closed after this duration.
    /// <see cref="TimeSpan.Zero"/> disables idle trimming. Default is 1 minute.
    /// </summary>
    public TimeSpan IdleConnectionTimeout { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>Gets or sets the connection timeout.</summary>
    public TimeSpan ConnectTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Gets or sets the command execution timeout.</summary>
    public TimeSpan CommandTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets the socket send timeout.</summary>
    public TimeSpan SendTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets the socket receive timeout.</summary>
    public TimeSpan ReceiveTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets whether to use SSL/TLS.</summary>
    public bool UseSsl { get; set; }

    /// <summary>Gets or sets the SSL host name for certificate validation.</summary>
    public string? SslHost { get; set; }

    /// <summary>Optional remote certificate validation callback for TLS.</summary>
    public RemoteCertificateValidationCallback? RemoteCertificateValidationCallback { get; set; }

    /// <summary>Optional client certificates for mutual TLS.</summary>
    public X509CertificateCollection? ClientCertificates { get; set; }

    /// <summary>Gets or sets the client name to identify the connection.</summary>
    public string? ClientName { get; set; }

    /// <summary>Gets or sets whether to automatically reconnect on connection failure.</summary>
    public bool AutoReconnect { get; set; } = true;

    /// <summary>Gets or sets the delay between reconnection attempts.</summary>
    public TimeSpan ReconnectDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Gets or sets the maximum number of reconnection attempts.</summary>
    public int MaxReconnectAttempts { get; set; } = 3;

    /// <summary>Optional diagnostics hooks for redirects, reconnects, and failovers.</summary>
    public IRedisDiagnostics? Diagnostics { get; set; }

    /// <summary>
    /// Protocol preference. Default is <see cref="RespProtocol.Auto"/> (try RESP3, fall back to RESP2).
    /// </summary>
    public RespProtocol PreferredProtocol { get; set; } = RespProtocol.Auto;

    /// <summary>
    /// When true, non-blocking commands share multiplexed socket(s). Blocking commands, pipelines,
    /// and transactions still use exclusive pooled connections. Default is true.
    /// </summary>
    public bool EnableMultiplexing { get; set; } = true;

    /// <summary>
    /// Number of shared multiplex sockets when <see cref="EnableMultiplexing"/> is true.
    /// Default is 2 to allow concurrent write pipelines under load.
    /// </summary>
    public int MultiplexConnectionCount { get; set; } = 2;

    /// <summary>
    /// Parses a connection string into settings.
    /// Supports: key=value;..., cluster://..., sentinel://..., host:port, [::1]:6379.
    /// </summary>
    public static ConnectionSettings Parse(string connectionString)
        => ConnectionSettingsParser.Parse(connectionString);

    /// <summary>
    /// Creates a copy of these settings.
    /// </summary>
    public ConnectionSettings Clone()
    {
        return new ConnectionSettings
        {
            Mode = Mode,
            Host = Host,
            Port = Port,
            Endpoints = new List<(string Host, int Port)>(Endpoints),
            AddressMap = new Dictionary<string, string>(AddressMap),
            SentinelMasterName = SentinelMasterName,
            AddressFamily = AddressFamily,
            Password = Password,
            Username = Username,
            Database = Database,
            MaxPoolSize = MaxPoolSize,
            MinPoolSize = MinPoolSize,
            ClusterMaxPoolSize = ClusterMaxPoolSize,
            IdleConnectionTimeout = IdleConnectionTimeout,
            ConnectTimeout = ConnectTimeout,
            CommandTimeout = CommandTimeout,
            SendTimeout = SendTimeout,
            ReceiveTimeout = ReceiveTimeout,
            UseSsl = UseSsl,
            SslHost = SslHost,
            RemoteCertificateValidationCallback = RemoteCertificateValidationCallback,
            ClientCertificates = ClientCertificates,
            ClientName = ClientName,
            AutoReconnect = AutoReconnect,
            ReconnectDelay = ReconnectDelay,
            MaxReconnectAttempts = MaxReconnectAttempts,
            Diagnostics = Diagnostics,
            PreferredProtocol = PreferredProtocol,
            EnableMultiplexing = EnableMultiplexing,
            MultiplexConnectionCount = MultiplexConnectionCount
        };
    }

    /// <summary>
    /// Creates settings for a specific endpoint.
    /// </summary>
    public ConnectionSettings ForEndpoint(string host, int port)
    {
        var clone = Clone();
        clone.Host = host;
        clone.Port = port;
        return clone;
    }

    /// <inheritdoc />
    public override string ToString()
        => $"host={Host};port={Port};database={Database};maxpoolsize={MaxPoolSize}";
}
