using System;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// Indicates that a property should be ignored when mapping to/from Redis hash.
/// </summary>
[AttributeUsage(AttributeTargets.Property, AllowMultiple = false)]
public sealed class RedisIgnoreAttribute : Attribute
{
}
