namespace Equinoctial.Redis.Commands;

/// <summary>
/// Condition for SET command.
/// </summary>
public enum SetCondition
{
    /// <summary>No condition.</summary>
    None,
    /// <summary>Only set if key does not exist (NX).</summary>
    NotExists,
    /// <summary>Only set if key already exists (XX).</summary>
    Exists
}
