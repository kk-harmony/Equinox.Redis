using System;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Abstractions;

/// <summary>
/// High-level interface for Redis stack operations (LIFO) with JSON serialization.
/// </summary>
public interface IRedisStack<T>
{
    /// <summary>
    /// Gets the key used for the stack.
    /// </summary>
    string Key { get; }

    /// <summary>
    /// Pushes an item onto the top of the stack.
    /// </summary>
    Task PushAsync(T item);

    /// <summary>
    /// Removes and returns the item from the top of the stack.
    /// </summary>
    Task<T?> PopAsync();

    /// <summary>
    /// Returns the item at the top without removing it.
    /// </summary>
    Task<T?> PeekAsync();

    /// <summary>
    /// Gets the number of items in the stack.
    /// </summary>
    Task<long> CountAsync();

    /// <summary>
    /// Clears all items from the stack.
    /// </summary>
    Task ClearAsync();

    /// <summary>
    /// Gets all items from top to bottom without removing them.
    /// </summary>
    Task<T?[]> GetAllAsync();

    /// <summary>
    /// Sets the expiry time for the stack.
    /// </summary>
    Task<bool> SetExpiryAsync(TimeSpan expiry);

    /// <summary>
    /// Gets the remaining time to live for the stack.
    /// </summary>
    Task<TimeSpan?> GetTimeToLiveAsync();
}
