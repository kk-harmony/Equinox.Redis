using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Equinoctial.Redis.Connection;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Provides Redis Pub/Sub commands and subscriber creation.
/// </summary>
public sealed class PubSubCommands
{
    private readonly ICommandExecutor _executor;
    private readonly Func<ConnectionSettings> _subscriberSettings;

    internal PubSubCommands(ICommandExecutor executor, ConnectionSettings settings)
        : this(executor, () => settings)
    {
    }

    internal PubSubCommands(ICommandExecutor executor, Func<ConnectionSettings> subscriberSettings)
    {
        _executor = executor;
        _subscriberSettings = subscriberSettings ?? throw new ArgumentNullException(nameof(subscriberSettings));
    }

    /// <summary>
    /// Creates a subscriber (not yet connected). Prefer <see cref="CreateSubscriberAsync"/>.
    /// </summary>
    public RedisSubscriber CreateSubscriber()
        => new RedisSubscriber(_subscriberSettings());

    /// <summary>
    /// Creates and connects a dedicated pub/sub subscriber.
    /// </summary>
    public async Task<RedisSubscriber> CreateSubscriberAsync(CancellationToken ct = default)
    {
        var subscriber = new RedisSubscriber(_subscriberSettings());
        await subscriber.ConnectAsync(ct).ConfigureAwait(false);
        return subscriber;
    }

    /// <summary>
    /// Publishes a message to a channel.
    /// </summary>
    public async Task<long> PublishAsync(string channel, string message, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "PUBLISH", channel, message }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Publishes a message to a sharded channel (Redis 7+). In cluster mode the channel is used as the routing key.
    /// </summary>
    public async Task<long> SPublishAsync(string channel, string message, CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "SPUBLISH", channel, message }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Gets the number of subscribers for channels.
    /// </summary>
    public Task<Dictionary<string, long>> NumSubAsync(params string[] channels)
        => NumSubAsync(channels, CancellationToken.None);

    /// <summary>
    /// Gets the number of subscribers for channels.
    /// </summary>
    public async Task<Dictionary<string, long>> NumSubAsync(string[] channels, CancellationToken ct)
    {
        var command = new string[channels.Length + 2];
        command[0] = "PUBSUB";
        command[1] = "NUMSUB";
        Array.Copy(channels, 0, command, 2, channels.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return ParseChannelCounts(result);
    }

    /// <summary>
    /// Gets the number of pattern subscribers.
    /// </summary>
    public async Task<long> NumPatAsync(CancellationToken ct = default)
    {
        var result = await _executor.ExecuteAsync(new[] { "PUBSUB", "NUMPAT" }, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsInteger() ?? 0;
    }

    /// <summary>
    /// Lists active channels.
    /// </summary>
    public async Task<string[]> ChannelsAsync(string? pattern = null, CancellationToken ct = default)
    {
        var command = pattern != null
            ? new[] { "PUBSUB", "CHANNELS", pattern }
            : new[] { "PUBSUB", "CHANNELS" };

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Lists shard channels (Redis 7.0+).
    /// </summary>
    public async Task<string[]> ShardChannelsAsync(string? pattern = null, CancellationToken ct = default)
    {
        var command = pattern != null
            ? new[] { "PUBSUB", "SHARDCHANNELS", pattern }
            : new[] { "PUBSUB", "SHARDCHANNELS" };

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return result.AsStringArray() ?? Array.Empty<string>();
    }

    /// <summary>
    /// Gets the number of shard subscribers (Redis 7.0+).
    /// </summary>
    public Task<Dictionary<string, long>> ShardNumSubAsync(params string[] channels)
        => ShardNumSubAsync(channels, CancellationToken.None);

    /// <summary>
    /// Gets the number of shard subscribers (Redis 7.0+).
    /// </summary>
    public async Task<Dictionary<string, long>> ShardNumSubAsync(string[] channels, CancellationToken ct)
    {
        var command = new string[channels.Length + 2];
        command[0] = "PUBSUB";
        command[1] = "SHARDNUMSUB";
        Array.Copy(channels, 0, command, 2, channels.Length);

        var result = await _executor.ExecuteAsync(command, ct).ConfigureAwait(false);
        result.ThrowIfError();
        return ParseChannelCounts(result);
    }

    private static Dictionary<string, long> ParseChannelCounts(Protocol.RespValue result)
    {
        var array = result.AsArray();
        var dict = new Dictionary<string, long>();

        if (array == null)
            return dict;

        for (var i = 0; i < array.Length - 1; i += 2)
        {
            var channel = array[i].AsString();
            var count = array[i + 1].AsInteger() ?? 0;
            if (channel != null)
                dict[channel] = count;
        }

        return dict;
    }
}
