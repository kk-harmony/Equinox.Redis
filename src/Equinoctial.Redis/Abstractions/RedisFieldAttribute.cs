using System;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// Specifies a custom field name for a property when mapping to Redis hash.
/// </summary>
[AttributeUsage(AttributeTargets.Property, AllowMultiple = false)]
public sealed class RedisFieldAttribute : Attribute
{
    /// <summary>
    /// Gets the custom field name to use in Redis.
    /// </summary>
    public string Name { get; }

    /// <summary>
    /// Initializes a new instance with the specified field name.
    /// </summary>
    /// <param name="name">The field name to use in Redis hash.</param>
    public RedisFieldAttribute(string name)
    {
        Name = name ?? throw new ArgumentNullException(nameof(name));
    }
}
