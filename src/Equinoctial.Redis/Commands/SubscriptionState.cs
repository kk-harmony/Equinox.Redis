using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Tracks active subscriptions and pending subscribe/unsubscribe confirmations.
/// </summary>
internal sealed class SubscriptionState
{
    private readonly HashSet<string> _channels = new(StringComparer.Ordinal);
    private readonly HashSet<string> _patterns = new(StringComparer.Ordinal);
    private readonly Dictionary<string, TaskCompletionSource<bool>> _pending =
        new(StringComparer.Ordinal);
    private readonly object _lock = new();

    public IReadOnlyCollection<string> SnapshotChannels()
    {
        lock (_lock) return new List<string>(_channels);
    }

    public IReadOnlyCollection<string> SnapshotPatterns()
    {
        lock (_lock) return new List<string>(_patterns);
    }

    public (string[] Channels, string[] Patterns) SnapshotAll()
    {
        lock (_lock)
            return (new List<string>(_channels).ToArray(), new List<string>(_patterns).ToArray());
    }

    public TaskCompletionSource<bool> RegisterPending(string command, string name)
    {
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_lock)
            _pending[Key(command, name)] = tcs;
        return tcs;
    }

    public void CompletePending(string command, string? name)
    {
        if (name == null) return;

        TaskCompletionSource<bool>? tcs;
        lock (_lock)
            _pending.TryGetValue(Key(command, name), out tcs);

        tcs?.TrySetResult(true);
    }

    public void ApplyChange(string[] names, bool isPattern, bool subscribe)
    {
        lock (_lock)
        {
            foreach (var name in names)
            {
                if (subscribe)
                {
                    if (isPattern) _patterns.Add(name);
                    else _channels.Add(name);
                }
                else
                {
                    if (isPattern) _patterns.Remove(name);
                    else _channels.Remove(name);
                }
            }
        }
    }

    public void Clear()
    {
        lock (_lock)
        {
            _channels.Clear();
            _patterns.Clear();
            _pending.Clear();
        }
    }

    private static string Key(string command, string name) => command + "\0" + name;
}
