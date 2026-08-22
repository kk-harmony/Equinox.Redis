using System;

namespace Equinoctial.Redis.Cluster;

/// <summary>
/// Represents a node in a Redis cluster.
/// </summary>
public sealed class ClusterNode
{
    /// <summary>Gets the node ID.</summary>
    public string NodeId { get; }

    /// <summary>Gets the host address.</summary>
    public string Host { get; }

    /// <summary>Gets the port number.</summary>
    public int Port { get; }

    /// <summary>Gets whether this is a master node.</summary>
    public bool IsMaster { get; }

    /// <summary>Gets the master node ID if this is a replica.</summary>
    public string? MasterId { get; }

    /// <summary>Gets the slot range start (inclusive).</summary>
    public int SlotStart { get; set; }

    /// <summary>Gets the slot range end (inclusive).</summary>
    public int SlotEnd { get; set; }

    /// <summary>
    /// Creates a new cluster node.
    /// </summary>
    public ClusterNode(string nodeId, string host, int port, bool isMaster, string? masterId = null)
    {
        NodeId = nodeId ?? throw new ArgumentNullException(nameof(nodeId));
        Host = host ?? throw new ArgumentNullException(nameof(host));
        Port = port;
        IsMaster = isMaster;
        MasterId = masterId;
    }

    /// <summary>
    /// Gets the endpoint string (host:port).
    /// </summary>
    public string Endpoint => $"{Host}:{Port}";

    /// <inheritdoc />
    public override string ToString() => $"{Endpoint} ({(IsMaster ? "master" : "replica")})";

    /// <inheritdoc />
    public override bool Equals(object? obj)
    {
        return obj is ClusterNode other && 
               string.Equals(Host, other.Host, StringComparison.OrdinalIgnoreCase) && 
               Port == other.Port;
    }

    /// <inheritdoc />
    public override int GetHashCode()
    {
        unchecked
        {
            var hash = 17;
            hash = hash * 31 + Host.ToLowerInvariant().GetHashCode();
            hash = hash * 31 + Port.GetHashCode();
            return hash;
        }
    }
}
