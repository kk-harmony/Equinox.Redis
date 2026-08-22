namespace Equinoctial.Redis.Commands;

/// <summary>
/// Specifies the side of a list operation.
/// </summary>
public enum ListSide
{
    /// <summary>Left side (head).</summary>
    Left,
    /// <summary>Right side (tail).</summary>
    Right
}

/// <summary>
/// Specifies the position for list insert operations.
/// </summary>
public enum ListInsertPosition
{
    /// <summary>Insert before the pivot.</summary>
    Before,
    /// <summary>Insert after the pivot.</summary>
    After
}
