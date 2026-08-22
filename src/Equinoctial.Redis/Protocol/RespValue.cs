using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;

namespace Equinoctial.Redis.Protocol;

/// <summary>
/// Represents a value in the Redis Serialization Protocol (RESP2 / RESP3).
/// Scalars (integer/boolean/double) are stored without boxing.
/// </summary>
public readonly struct RespValue
{
    /// <summary>Gets the type of this RESP value.</summary>
    public RespType Type { get; }

    private readonly object? _ref;
    private readonly long _number;

    /// <summary>Gets a null RESP value.</summary>
    public static RespValue Null => new(RespType.Null, null, 0);

    /// <summary>Gets an OK simple string RESP value.</summary>
    public static RespValue Ok => new(RespType.SimpleString, "OK", 0);

    private RespValue(RespType type, object? refValue, long number)
    {
        Type = type;
        _ref = refValue;
        _number = number;
    }

    /// <summary>Creates a simple string RESP value.</summary>
    public static RespValue SimpleString(string value) => new(RespType.SimpleString, value, 0);

    /// <summary>Creates an error RESP value.</summary>
    public static RespValue Error(string message) => new(RespType.Error, message, 0);

    /// <summary>Creates an integer RESP value.</summary>
    public static RespValue Integer(long value) => new(RespType.Integer, null, value);

    /// <summary>Creates a bulk string RESP value.</summary>
    public static RespValue BulkString(byte[]? value) => value == null
        ? Null
        : new(RespType.BulkString, value, 0);

    /// <summary>Creates an array RESP value.</summary>
    public static RespValue Array(RespValue[]? values) => values == null
        ? Null
        : new(RespType.Array, values, 0);

    /// <summary>Creates a boolean RESP value.</summary>
    public static RespValue Boolean(bool value) => new(RespType.Boolean, null, value ? 1L : 0L);

    /// <summary>Creates a double RESP value.</summary>
    public static RespValue Double(double value)
        => new(RespType.Double, null, BitConverter.DoubleToInt64Bits(value));

    /// <summary>Creates a big number RESP value (stored as decimal string).</summary>
    public static RespValue BigNumber(string value) => new(RespType.BigNumber, value, 0);

    /// <summary>Creates a blob error RESP value.</summary>
    public static RespValue BlobError(string message) => new(RespType.BlobError, message, 0);

    /// <summary>Creates a verbatim string RESP value.</summary>
    public static RespValue VerbatimString(string value) => new(RespType.VerbatimString, value, 0);

    /// <summary>Creates a map RESP value from alternating key/value pairs.</summary>
    public static RespValue Map(RespValue[] pairs) => new(RespType.Map, pairs, 0);

    /// <summary>Creates a set RESP value.</summary>
    public static RespValue Set(RespValue[] values) => new(RespType.Set, values, 0);

    /// <summary>Creates a push RESP value.</summary>
    public static RespValue Push(RespValue[] values) => new(RespType.Push, values, 0);

    /// <summary>Gets whether this value is null.</summary>
    public bool IsNull => Type == RespType.Null;

    /// <summary>Gets whether this value is an error.</summary>
    public bool IsError => Type == RespType.Error || Type == RespType.BlobError;

    /// <summary>Gets whether this value is the "OK" simple string.</summary>
    public bool IsOk => Type == RespType.SimpleString && "OK".Equals(_ref as string, StringComparison.Ordinal);

    /// <summary>Gets whether this value is "QUEUED" (for transactions).</summary>
    public bool IsQueued => Type == RespType.SimpleString && "QUEUED".Equals(_ref as string, StringComparison.Ordinal);

    /// <summary>Gets this value as a string, or null if not applicable.</summary>
    public string? AsString()
    {
        return Type switch
        {
            RespType.SimpleString => _ref as string,
            RespType.BulkString when _ref is byte[] bytes => Encoding.UTF8.GetString(bytes),
            RespType.VerbatimString => _ref as string,
            RespType.BigNumber => _ref as string,
            RespType.Integer => _number.ToString(CultureInfo.InvariantCulture),
            RespType.Double => BitConverter.Int64BitsToDouble(_number).ToString(CultureInfo.InvariantCulture),
            RespType.Boolean => _number != 0 ? "1" : "0",
            _ => null
        };
    }

    /// <summary>Gets this value as a boolean, or null if not applicable.</summary>
    public bool? AsBoolean()
    {
        return Type switch
        {
            RespType.Boolean => _number != 0,
            RespType.Integer => _number == 1,
            _ => null
        };
    }

    /// <summary>Gets this value as a double, or null if not applicable.</summary>
    public double? AsDouble()
    {
        return Type switch
        {
            RespType.Double => BitConverter.Int64BitsToDouble(_number),
            RespType.Integer => _number,
            RespType.BulkString when _ref is byte[] bytes =>
                double.TryParse(Encoding.UTF8.GetString(bytes), NumberStyles.Float, CultureInfo.InvariantCulture, out var d) ? d : null,
            RespType.SimpleString when _ref is string s =>
                double.TryParse(s, NumberStyles.Float, CultureInfo.InvariantCulture, out var d) ? d : null,
            _ => null
        };
    }

    /// <summary>Gets this value as a long integer, or null if not applicable.</summary>
    public long? AsInteger()
    {
        return Type switch
        {
            RespType.Integer => _number,
            RespType.Boolean => _number,
            RespType.BulkString when _ref is byte[] bytes =>
                long.TryParse(Encoding.UTF8.GetString(bytes), out var result) ? result : null,
            _ => null
        };
    }

    /// <summary>Gets this value as a byte array, or null if not applicable.</summary>
    public byte[]? AsBytes()
    {
        return Type switch
        {
            RespType.BulkString => _ref as byte[],
            RespType.SimpleString when _ref is string s => Encoding.UTF8.GetBytes(s),
            RespType.VerbatimString when _ref is string s => Encoding.UTF8.GetBytes(s),
            _ => null
        };
    }

    /// <summary>Gets this value as an array of RESP values, or null if not applicable.</summary>
    public RespValue[]? AsArray() => Type switch
    {
        RespType.Array or RespType.Push or RespType.Set or RespType.Map => _ref as RespValue[],
        _ => null
    };

    /// <summary>Gets this value as a set of RESP values.</summary>
    public RespValue[]? AsSet() => Type == RespType.Set ? _ref as RespValue[] : AsArray();

    /// <summary>Gets this value as a map of string keys to RESP values.</summary>
    public Dictionary<string, RespValue>? AsMap()
    {
        if (Type != RespType.Map || _ref is not RespValue[] pairs)
            return null;

        var map = new Dictionary<string, RespValue>(pairs.Length / 2);
        for (var i = 0; i + 1 < pairs.Length; i += 2)
        {
            var key = pairs[i].AsString();
            if (key != null)
                map[key] = pairs[i + 1];
        }

        return map;
    }

    /// <summary>Gets this value as an array of strings.</summary>
    public string?[]? AsStringArray()
    {
        var array = AsArray();
        if (array == null)
            return null;

        var result = new string?[array.Length];
        for (var i = 0; i < array.Length; i++)
            result[i] = array[i].AsString();
        return result;
    }

    /// <summary>Gets the error message if this is an error value.</summary>
    public string? GetErrorMessage() => Type is RespType.Error or RespType.BlobError
        ? _ref as string
        : null;

    /// <summary>Throws a RedisException if this value is an error.</summary>
    public void ThrowIfError()
    {
        if (IsError)
            throw new RedisException(_ref as string ?? "Unknown error");
    }

    /// <summary>Gets the value, throwing if this is an error.</summary>
    public RespValue GetValueOrThrow()
    {
        ThrowIfError();
        return this;
    }

    /// <inheritdoc />
    public override string ToString()
    {
        return Type switch
        {
            RespType.Null => "(nil)",
            RespType.SimpleString => $"+{_ref}",
            RespType.Error => $"-{_ref}",
            RespType.BlobError => $"!{_ref}",
            RespType.Integer => $":{_number}",
            RespType.Boolean => $"#{(_number != 0 ? "t" : "f")}",
            RespType.Double => $",{BitConverter.Int64BitsToDouble(_number)}",
            RespType.BigNumber => $"({_ref}",
            RespType.VerbatimString => $"={_ref}",
            RespType.BulkString when _ref is byte[] bytes => $"${bytes.Length} {Encoding.UTF8.GetString(bytes)}",
            RespType.Array when _ref is RespValue[] arr => $"*{arr.Length}",
            RespType.Map when _ref is RespValue[] map => $"%{map.Length / 2}",
            RespType.Set when _ref is RespValue[] set => $"~{set.Length}",
            RespType.Push when _ref is RespValue[] push => $">{push.Length}",
            _ => "(unknown)"
        };
    }
}
