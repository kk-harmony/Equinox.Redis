using System;
using System.Collections.Generic;

namespace Equinoctial.Redis.Cluster;

/// <summary>
/// Immutable snapshot of Redis cluster slot → node mappings.
/// Refresh replaces the whole map; MOVED hints produce a new snapshot via <see cref="WithUpdatedSlot"/>.
/// </summary>
public sealed class ClusterSlotMap
{
    private const int TotalSlots = 16384;
    private readonly ClusterNode?[] _slotToNode;
    private readonly Dictionary<string, ClusterNode> _nodesByEndpoint;
    private readonly List<ClusterNode> _masters;
    private readonly List<ClusterNode> _replicas;

    /// <summary>Creates an empty slot map.</summary>
    public ClusterSlotMap()
    {
        _slotToNode = new ClusterNode?[TotalSlots];
        _nodesByEndpoint = new Dictionary<string, ClusterNode>(StringComparer.OrdinalIgnoreCase);
        _masters = new List<ClusterNode>();
        _replicas = new List<ClusterNode>();
    }

    private ClusterSlotMap(
        ClusterNode?[] slotToNode,
        Dictionary<string, ClusterNode> nodesByEndpoint,
        List<ClusterNode> masters,
        List<ClusterNode> replicas)
    {
        _slotToNode = slotToNode;
        _nodesByEndpoint = nodesByEndpoint;
        _masters = masters;
        _replicas = replicas;
    }

    /// <summary>Gets all master nodes.</summary>
    public IReadOnlyList<ClusterNode> Masters => _masters;

    /// <summary>Gets all replica nodes.</summary>
    public IReadOnlyList<ClusterNode> Replicas => _replicas;

    /// <summary>Gets all nodes.</summary>
    public IEnumerable<ClusterNode> AllNodes
    {
        get
        {
            foreach (var node in _masters) yield return node;
            foreach (var node in _replicas) yield return node;
        }
    }

    /// <summary>Gets the node responsible for the given slot.</summary>
    public ClusterNode? GetNodeForSlot(int slot)
    {
        if (slot < 0 || slot >= TotalSlots)
            throw new ArgumentOutOfRangeException(nameof(slot), $"Slot must be 0-{TotalSlots - 1}");

        return _slotToNode[slot];
    }

    /// <summary>Gets the node for a given key.</summary>
    public ClusterNode? GetNodeForKey(string key)
        => GetNodeForSlot(Crc16.GetSlot(key));

    /// <summary>Gets the node for a binary key.</summary>
    public ClusterNode? GetNodeForKey(byte[] key)
        => GetNodeForSlot(Crc16.GetSlot(key));

    /// <summary>Gets a node by its endpoint.</summary>
    public ClusterNode? GetNodeByEndpoint(string endpoint)
    {
        _nodesByEndpoint.TryGetValue(endpoint, out var node);
        return node;
    }

    /// <summary>Gets a node by host and port.</summary>
    public ClusterNode? GetNodeByEndpoint(string host, int port)
        => GetNodeByEndpoint($"{host}:{port}");

    /// <summary>
    /// Adds a node with its slot range (used while building a fresh map during CLUSTER SLOTS parse).
    /// </summary>
    public void AddNode(ClusterNode node, int slotStart, int slotEnd)
    {
        node.SlotStart = slotStart;
        node.SlotEnd = slotEnd;

        if (_nodesByEndpoint.TryGetValue(node.Endpoint, out var existing))
            node = existing;
        else
            _nodesByEndpoint[node.Endpoint] = node;

        if (node.IsMaster)
        {
            if (!_masters.Contains(node))
                _masters.Add(node);

            for (var slot = slotStart; slot <= slotEnd; slot++)
                _slotToNode[slot] = node;
        }
        else if (!_replicas.Contains(node))
        {
            _replicas.Add(node);
        }
    }

    /// <summary>
    /// Returns a new map with a single slot updated (MOVED hint). Does not mutate this instance.
    /// </summary>
    public ClusterSlotMap WithUpdatedSlot(int slot, ClusterNode node)
    {
        if (slot < 0 || slot >= TotalSlots)
            throw new ArgumentOutOfRangeException(nameof(slot));

        var slots = (ClusterNode?[])_slotToNode.Clone();
        var nodes = new Dictionary<string, ClusterNode>(_nodesByEndpoint, StringComparer.OrdinalIgnoreCase);
        var masters = new List<ClusterNode>(_masters);
        var replicas = new List<ClusterNode>(_replicas);

        if (!nodes.TryGetValue(node.Endpoint, out var existing))
        {
            nodes[node.Endpoint] = node;
            if (node.IsMaster && !masters.Contains(node))
                masters.Add(node);
            existing = node;
        }

        slots[slot] = existing;
        return new ClusterSlotMap(slots, nodes, masters, replicas);
    }

    /// <summary>Clears mappings (only for builders that reuse an empty instance).</summary>
    public void Clear()
    {
        Array.Clear(_slotToNode, 0, _slotToNode.Length);
        _nodesByEndpoint.Clear();
        _masters.Clear();
        _replicas.Clear();
    }

    /// <summary>Gets whether the slot map is fully populated.</summary>
    public bool IsComplete
    {
        get
        {
            for (var i = 0; i < TotalSlots; i++)
            {
                if (_slotToNode[i] == null)
                    return false;
            }
            return true;
        }
    }
}
