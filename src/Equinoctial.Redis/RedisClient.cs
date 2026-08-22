using System;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Cluster;
using Equinoctial.Redis.Commands;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;
using Equinoctial.Redis.Sentinel;

namespace Equinoctial.Redis;

/// <summary>
/// Main Redis client providing command APIs for standalone, cluster, and sentinel modes.
/// </summary>
public sealed class RedisClient : ICommandExecutor, IAsyncDisposable, IDisposable
{
    private readonly ICommandExecutor _executor;
    private readonly ConnectionPool? _pool;
    private readonly ClusterConnectionManager? _cluster;
    private readonly SentinelConnectionManager? _sentinel;
    private readonly ConnectionSettings _settings;
    private bool _disposed;

    /// <summary>Gets the connection settings.</summary>
    public ConnectionSettings Settings => _settings;

    /// <summary>Gets the connection mode.</summary>
    public RedisConnectionMode Mode => _settings.Mode;

    /// <summary>Gets string commands.</summary>
    public StringCommands Strings { get; }

    /// <summary>Gets list commands.</summary>
    public ListCommands Lists { get; }

    /// <summary>Gets set commands.</summary>
    public SetCommands Sets { get; }

    /// <summary>Gets hash commands.</summary>
    public HashCommands Hashes { get; }

    /// <summary>Gets sorted set commands.</summary>
    public SortedSetCommands SortedSets { get; }

    /// <summary>Gets key commands.</summary>
    public KeyCommands Keys { get; }

    /// <summary>Gets server commands.</summary>
    public ServerCommands Server { get; }

    /// <summary>Gets stream commands.</summary>
    public StreamCommands Streams { get; }

    /// <summary>Gets transaction commands.</summary>
    public TransactionCommands Transactions { get; }

    /// <summary>Gets pub/sub commands.</summary>
    public PubSubCommands PubSub { get; }

    /// <summary>Gets bitmap commands.</summary>
    public BitmapCommands Bitmaps { get; }

    /// <summary>Gets HyperLogLog commands.</summary>
    public HyperLogLogCommands HyperLogLog { get; }

    /// <summary>Gets geospatial commands.</summary>
    public GeoCommands Geo { get; }

    /// <summary>
    /// Initializes a new Redis client. Call <see cref="WarmupAsync"/> (or <see cref="ConnectAsync"/>) before use in cluster/sentinel modes.
    /// </summary>
    public RedisClient(ConnectionSettings settings)
    {
        _settings = settings ?? throw new ArgumentNullException(nameof(settings));

        switch (settings.Mode)
        {
            case RedisConnectionMode.Cluster:
                _cluster = new ClusterConnectionManager(settings);
                _executor = _cluster;
                Transactions = new TransactionCommands(_cluster);
                break;

            case RedisConnectionMode.Sentinel:
                _sentinel = new SentinelConnectionManager(settings);
                _executor = _sentinel;
                Transactions = new TransactionCommands(_sentinel);
                break;

            default:
                _pool = new ConnectionPool(settings);
                _executor = new PoolCommandExecutor(_pool);
                Transactions = new TransactionCommands(_pool);
                break;
        }

        Strings = new StringCommands(this);
        Lists = new ListCommands(this);
        Sets = new SetCommands(this);
        Hashes = new HashCommands(this);
        SortedSets = new SortedSetCommands(this);
        Keys = new KeyCommands(this);
        Server = new ServerCommands(this);
        Streams = new StreamCommands(this);
        PubSub = new PubSubCommands(this, ResolvePubSubSettings);
        Bitmaps = new BitmapCommands(this);
        HyperLogLog = new HyperLogLogCommands(this);
        Geo = new GeoCommands(this);
    }

    /// <summary>
    /// Initializes a new Redis client from a connection string.
    /// </summary>
    public RedisClient(string connectionString)
        : this(ConnectionSettings.Parse(connectionString))
    {
    }

    /// <summary>Creates a client and warms up connections.</summary>
    public static async Task<RedisClient> ConnectAsync(string connectionString, CancellationToken ct = default)
    {
        var client = new RedisClient(connectionString);
        await client.WarmupAsync(ct).ConfigureAwait(false);
        return client;
    }

    /// <summary>Creates a client and warms up connections.</summary>
    public static async Task<RedisClient> ConnectAsync(ConnectionSettings settings, CancellationToken ct = default)
    {
        var client = new RedisClient(settings);
        await client.WarmupAsync(ct).ConfigureAwait(false);
        return client;
    }

    /// <summary>
    /// Warms the pool (standalone), discovers cluster slots, or connects via sentinel.
    /// </summary>
    public async Task WarmupAsync(CancellationToken ct = default)
    {
        if (_pool != null)
            await _pool.WarmupAsync(ct).ConfigureAwait(false);
        else if (_cluster != null)
            await _cluster.ConnectAsync(ct).ConfigureAwait(false);
        else if (_sentinel != null)
            await _sentinel.ConnectAsync(ct).ConfigureAwait(false);
    }

    /// <summary>Pings the Redis server.</summary>
    public ValueTask<string> PingAsync(CancellationToken ct = default)
        => Server.PingAsync(null, ct);

    /// <summary>
    /// Creates a pipeline. Prefer this for bulk/concurrent commands on one connection instead of
    /// <c>Task.WhenAll</c> of individual calls (which borrow a pooled connection per command).
    /// Cluster pipelines require same-slot keys (hash tags).
    /// </summary>
    public RedisPipeline CreatePipeline()
    {
        if (_pool != null)
            return new RedisPipeline(_pool);
        if (_cluster != null)
            return new RedisPipeline(_cluster);
        if (_sentinel != null)
            return new RedisPipeline(_sentinel);
        throw new InvalidOperationException("No pipeline backend");
    }

    /// <summary>Begins a connection-affine MULTI/EXEC transaction (standalone/sentinel).</summary>
    public Task<RedisTransaction> BeginTransactionAsync(CancellationToken ct = default)
        => Transactions.BeginAsync(ct);

    /// <summary>Begins a cluster transaction on the node owning <paramref name="routingKey"/>.</summary>
    public Task<RedisTransaction> BeginTransactionAsync(string routingKey, CancellationToken ct = default)
        => Transactions.BeginAsync(routingKey, ct);

    /// <inheritdoc />
    public ValueTask<RespValue> ExecuteAsync(string[] command, CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisClient));

        return _executor.ExecuteAsync(command, ct);
    }

    /// <inheritdoc />
    public ValueTask<RespValue> ExecuteAsync(string command, byte[][] args, CancellationToken ct = default)
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(RedisClient));

        return _executor.ExecuteAsync(command, args, ct);
    }

    /// <summary>Executes a raw Redis command.</summary>
    public ValueTask<RespValue> ExecuteRawAsync(string command, string[] args, CancellationToken ct = default)
    {
        var fullCommand = new string[args.Length + 1];
        fullCommand[0] = command;
        Array.Copy(args, 0, fullCommand, 1, args.Length);
        return ExecuteAsync(fullCommand, ct);
    }

    private ConnectionSettings ResolvePubSubSettings()
    {
        if (_sentinel?.CurrentMaster is { } master)
        {
            var settings = _settings.ForEndpoint(master.Host, master.Port);
            settings.Mode = RedisConnectionMode.Standalone;
            return settings;
        }

        if (_cluster != null)
        {
            var masters = _cluster.SlotMap.Masters;
            if (masters.Count > 0)
            {
                var node = masters[0];
                var settings = _settings.ForEndpoint(node.Host, node.Port);
                settings.Mode = RedisConnectionMode.Standalone;
                return settings;
            }

            if (_settings.Endpoints.Count > 0)
            {
                var (host, port) = _settings.Endpoints[0];
                var settings = _settings.ForEndpoint(host, port);
                settings.Mode = RedisConnectionMode.Standalone;
                return settings;
            }
        }

        return _settings;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _pool?.Dispose();
        _cluster?.Dispose();
        _sentinel?.Dispose();
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        if (_pool != null)
            await _pool.DisposeAsync().ConfigureAwait(false);
        if (_cluster != null)
            await _cluster.DisposeAsync().ConfigureAwait(false);
        if (_sentinel != null)
            await _sentinel.DisposeAsync().ConfigureAwait(false);
    }
}
