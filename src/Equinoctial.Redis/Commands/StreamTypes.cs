using System.Collections.Generic;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Represents a stream entry.
/// </summary>
public sealed class StreamEntry
{
    /// <summary>Gets or sets the entry ID.</summary>
    public string Id { get; set; } = string.Empty;
    
    /// <summary>Gets or sets the entry fields.</summary>
    public Dictionary<string, string> Fields { get; set; } = new();
}

/// <summary>
/// Represents the result of a stream read operation.
/// </summary>
public sealed class StreamReadResult
{
    /// <summary>Gets or sets the stream key.</summary>
    public string Key { get; set; } = string.Empty;
    
    /// <summary>Gets or sets the entries read from the stream.</summary>
    public StreamEntry[] Entries { get; set; } = System.Array.Empty<StreamEntry>();
}

/// <summary>
/// Represents pending entries information.
/// </summary>
public sealed class PendingInfo
{
    /// <summary>Gets or sets the count of pending entries.</summary>
    public long Count { get; set; }
    
    /// <summary>Gets or sets the minimum pending entry ID.</summary>
    public string? MinId { get; set; }
    
    /// <summary>Gets or sets the maximum pending entry ID.</summary>
    public string? MaxId { get; set; }
}

/// <summary>
/// Represents a pending entry.
/// </summary>
public sealed class PendingEntry
{
    /// <summary>Gets or sets the entry ID.</summary>
    public string Id { get; set; } = string.Empty;
    
    /// <summary>Gets or sets the consumer name.</summary>
    public string Consumer { get; set; } = string.Empty;
    
    /// <summary>Gets or sets the idle time in milliseconds.</summary>
    public long IdleTimeMs { get; set; }
    
    /// <summary>Gets or sets the delivery count.</summary>
    public long DeliveryCount { get; set; }
}
