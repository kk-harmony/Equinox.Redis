using System;
using System.Collections.Generic;
using System.Reflection;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// Maps POCO objects to/from Redis hash field-value pairs with support for nested object flattening.
/// </summary>
public static class RedisHashMapper
{
    private const string FieldSeparator = ":";
    private const int MaxDepth = 10;

    /// <summary>
    /// Converts a POCO object to hash field-value pairs, flattening nested objects.
    /// </summary>
    public static Dictionary<string, string> ToHashEntries<T>(T obj) where T : class
    {
        if (obj == null)
            throw new ArgumentNullException(nameof(obj));

        var entries = new Dictionary<string, string>();
        FlattenObject(obj, typeof(T), string.Empty, entries, 0);
        return entries;
    }

    /// <summary>
    /// Converts hash field-value pairs to a POCO object, reconstructing nested objects.
    /// </summary>
    public static T FromHashEntries<T>(Dictionary<string, string?> entries) where T : class, new()
    {
        return (T)UnflattenObject(typeof(T), string.Empty, entries);
    }

    /// <summary>
    /// Gets changed fields between old and new object states.
    /// </summary>
    public static Dictionary<string, string> GetChangedFields<T>(T? oldObj, T newObj) where T : class
    {
        if (newObj == null)
            throw new ArgumentNullException(nameof(newObj));

        var newEntries = ToHashEntries(newObj);

        if (oldObj == null)
            return newEntries;

        var oldEntries = ToHashEntries(oldObj);
        var changed = new Dictionary<string, string>();

        foreach (var entry in newEntries)
        {
            if (!oldEntries.TryGetValue(entry.Key, out var oldValue) || oldValue != entry.Value)
            {
                changed[entry.Key] = entry.Value;
            }
        }

        return changed;
    }

    private static void FlattenObject(object obj, Type type, string prefix, Dictionary<string, string> entries, int depth)
    {
        if (depth > MaxDepth)
            throw new InvalidOperationException($"Maximum nesting depth ({MaxDepth}) exceeded. Possible circular reference.");

        var properties = type.GetProperties(BindingFlags.Public | BindingFlags.Instance);

        foreach (var prop in properties)
        {
            if (!prop.CanRead)
                continue;

            if (prop.GetCustomAttribute<RedisIgnoreAttribute>() != null)
                continue;

            var fieldName = GetFieldName(prop);
            var fullFieldName = string.IsNullOrEmpty(prefix) ? fieldName : $"{prefix}{FieldSeparator}{fieldName}";
            var value = prop.GetValue(obj);

            if (value == null)
                continue;

            var propType = prop.PropertyType;

            if (IsSimpleType(propType))
            {
                entries[fullFieldName] = SerializeSimpleValue(value, propType);
            }
            else if (IsComplexType(propType))
            {
                FlattenObject(value, propType, fullFieldName, entries, depth + 1);
            }
        }
    }

    private static object UnflattenObject(Type type, string prefix, Dictionary<string, string?> entries)
    {
        var obj = Activator.CreateInstance(type)!;
        var properties = type.GetProperties(BindingFlags.Public | BindingFlags.Instance);

        foreach (var prop in properties)
        {
            if (!prop.CanWrite)
                continue;

            if (prop.GetCustomAttribute<RedisIgnoreAttribute>() != null)
                continue;

            var fieldName = GetFieldName(prop);
            var fullFieldName = string.IsNullOrEmpty(prefix) ? fieldName : $"{prefix}{FieldSeparator}{fieldName}";
            var propType = prop.PropertyType;

            if (IsSimpleType(propType))
            {
                if (entries.TryGetValue(fullFieldName, out var value) && value != null)
                {
                    var propValue = DeserializeSimpleValue(value, propType);
                    prop.SetValue(obj, propValue);
                }
            }
            else if (IsComplexType(propType))
            {
                if (HasNestedFields(fullFieldName, entries))
                {
                    var nestedObj = UnflattenObject(propType, fullFieldName, entries);
                    prop.SetValue(obj, nestedObj);
                }
            }
        }

        return obj;
    }

    private static bool HasNestedFields(string prefix, Dictionary<string, string?> entries)
    {
        var searchPrefix = prefix + FieldSeparator;
        foreach (var key in entries.Keys)
        {
            if (key.StartsWith(searchPrefix, StringComparison.Ordinal))
                return true;
        }
        return false;
    }

    private static bool IsSimpleType(Type type)
    {
        return type == typeof(string)
            || type.IsPrimitive
            || type == typeof(decimal)
            || type == typeof(DateTime)
            || type == typeof(DateTimeOffset)
            || type == typeof(TimeSpan)
            || type == typeof(Guid)
            || type.IsEnum
            || (Nullable.GetUnderlyingType(type) != null && IsSimpleType(Nullable.GetUnderlyingType(type)!));
    }

    private static bool IsComplexType(Type type)
    {
        return type.IsClass
            && type != typeof(string)
            && !type.IsArray
            && !typeof(System.Collections.IEnumerable).IsAssignableFrom(type);
    }

    private static string GetFieldName(PropertyInfo prop)
    {
        var attr = prop.GetCustomAttribute<RedisFieldAttribute>();
        return attr?.Name ?? prop.Name;
    }

    private static string SerializeSimpleValue(object value, Type type)
    {
        if (type == typeof(string))
            return (string)value;

        if (type == typeof(DateTime))
            return ((DateTime)value).ToString("O");

        if (type == typeof(DateTimeOffset))
            return ((DateTimeOffset)value).ToString("O");

        if (type == typeof(TimeSpan))
            return ((TimeSpan)value).ToString("c");

        return value.ToString()!;
    }

    private static object? DeserializeSimpleValue(string value, Type type)
    {
        var underlyingType = Nullable.GetUnderlyingType(type);
        if (underlyingType != null)
        {
            if (string.IsNullOrEmpty(value))
                return null;
            type = underlyingType;
        }

        if (type == typeof(string))
            return value;

        if (type == typeof(int))
            return int.Parse(value);

        if (type == typeof(long))
            return long.Parse(value);

        if (type == typeof(double))
            return double.Parse(value);

        if (type == typeof(float))
            return float.Parse(value);

        if (type == typeof(decimal))
            return decimal.Parse(value);

        if (type == typeof(bool))
            return bool.Parse(value);

        if (type == typeof(DateTime))
            return DateTime.Parse(value);

        if (type == typeof(DateTimeOffset))
            return DateTimeOffset.Parse(value);

        if (type == typeof(TimeSpan))
            return TimeSpan.Parse(value);

        if (type == typeof(Guid))
            return Guid.Parse(value);

        if (type == typeof(byte))
            return byte.Parse(value);

        if (type == typeof(short))
            return short.Parse(value);

        if (type.IsEnum)
            return Enum.Parse(type, value);

        return null;
    }
}
