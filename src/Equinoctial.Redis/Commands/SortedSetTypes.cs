namespace Equinoctial.Redis.Commands;

/// <summary>
/// Condition for ZADD command.
/// </summary>
public enum ZAddCondition
{
    /// <summary>No condition.</summary>
    None,
    /// <summary>Only add new elements (NX).</summary>
    NotExists,
    /// <summary>Only update existing elements (XX).</summary>
    Exists
}

/// <summary>
/// Aggregate function for sorted set operations.
/// </summary>
public enum AggregateFunction
{
    /// <summary>Sum of scores.</summary>
    Sum,
    /// <summary>Minimum score.</summary>
    Min,
    /// <summary>Maximum score.</summary>
    Max
}
