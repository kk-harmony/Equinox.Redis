using System;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// Provides JSON serialization for Redis abstractions.
/// </summary>
public static class RedisSerializer
{
    private static readonly JsonSerializerOptions DefaultOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        PropertyNameCaseInsensitive = true
    };

    /// <summary>
    /// Serializes an object to JSON string.
    /// </summary>
    public static string Serialize<T>(T value)
    {
        if (value == null)
            return string.Empty;

        return JsonSerializer.Serialize(value, DefaultOptions);
    }

    /// <summary>
    /// Deserializes a JSON string to an object.
    /// </summary>
    public static T? Deserialize<T>(string? json)
    {
        if (string.IsNullOrEmpty(json))
            return default;

        return JsonSerializer.Deserialize<T>(json, DefaultOptions);
    }

    /// <summary>
    /// Serializes a value to string, handling primitives directly.
    /// </summary>
    public static string SerializeValue<T>(T value)
    {
        if (value == null)
            return string.Empty;

        var type = typeof(T);
        
        if (type == typeof(string))
            return value.ToString() ?? string.Empty;
        
        if (type.IsPrimitive || type == typeof(decimal) || type == typeof(DateTime) || type == typeof(Guid))
            return value.ToString() ?? string.Empty;

        return Serialize(value);
    }

    /// <summary>
    /// Deserializes a string to a value, handling primitives directly.
    /// </summary>
    public static T? DeserializeValue<T>(string? value)
    {
        if (string.IsNullOrEmpty(value))
            return default;

        var type = typeof(T);

        if (type == typeof(string))
            return (T)(object)value;

        if (type == typeof(int))
            return (T)(object)int.Parse(value);

        if (type == typeof(long))
            return (T)(object)long.Parse(value);

        if (type == typeof(double))
            return (T)(object)double.Parse(value);

        if (type == typeof(decimal))
            return (T)(object)decimal.Parse(value);

        if (type == typeof(bool))
            return (T)(object)bool.Parse(value);

        if (type == typeof(DateTime))
            return (T)(object)DateTime.Parse(value);

        if (type == typeof(Guid))
            return (T)(object)Guid.Parse(value);

        return Deserialize<T>(value);
    }
}
