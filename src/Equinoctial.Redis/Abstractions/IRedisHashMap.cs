using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level interface for Redis hash operations with POCO mapping support.
/// </summary>
public interface IRedisHashMap
{
    /// <summary>
    /// Gets the key used for the hash.
    /// </summary>
    string Key { get; }

    /// <summary>
    /// Sets a single field value.
    /// </summary>
    Task<bool> SetFieldAsync(string field, string value);

    /// <summary>
    /// Sets multiple field values.
    /// </summary>
    Task SetFieldsAsync(Dictionary<string, string> fields);

    /// <summary>
    /// Gets a single field value.
    /// </summary>
    Task<string?> GetFieldAsync(string field);

    /// <summary>
    /// Gets multiple field values.
    /// </summary>
    Task<Dictionary<string, string?>> GetFieldsAsync(params string[] fields);

    /// <summary>
    /// Gets all field-value pairs.
    /// </summary>
    Task<Dictionary<string, string>> GetAllAsync();

    /// <summary>
    /// Checks if a field exists.
    /// </summary>
    Task<bool> FieldExistsAsync(string field);

    /// <summary>
    /// Deletes a field.
    /// </summary>
    Task<bool> DeleteFieldAsync(string field);

    /// <summary>
    /// Gets the number of fields.
    /// </summary>
    Task<long> GetFieldCountAsync();

    /// <summary>
    /// Gets all field names.
    /// </summary>
    Task<string[]> GetFieldNamesAsync();

    /// <summary>
    /// Increments a field's integer value.
    /// </summary>
    Task<long> IncrementFieldAsync(string field, long increment = 1);

    /// <summary>
    /// Sets hash fields from a POCO object.
    /// </summary>
    Task SetObjectAsync<T>(T obj) where T : class;

    /// <summary>
    /// Gets hash fields as a POCO object.
    /// </summary>
    Task<T?> GetObjectAsync<T>() where T : class, new();

    /// <summary>
    /// Updates only the changed fields between old and new object states.
    /// </summary>
    Task UpdateFieldsAsync<T>(T? oldObj, T newObj) where T : class;

    /// <summary>
    /// Clears all fields from the hash.
    /// </summary>
    Task ClearAsync();

    /// <summary>
    /// Sets the expiry time for the hash.
    /// </summary>
    Task<bool> SetExpiryAsync(TimeSpan expiry);

    /// <summary>
    /// Gets the remaining time to live for the hash.
    /// </summary>
    Task<TimeSpan?> GetTimeToLiveAsync();
}
