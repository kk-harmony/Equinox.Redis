using System;

namespace Equinoctial.Redis.Commands;

/// <summary>BITOP operation.</summary>
public enum BitOperation
{
    And,
    Or,
    Xor,
    Not
}

/// <summary>Unit for BITCOUNT / BITPOS range.</summary>
public enum BitCountMode
{
    Byte,
    Bit
}

/// <summary>BITFIELD overflow mode.</summary>
public enum BitFieldOverflow
{
    Wrap,
    Sat,
    Fail
}

/// <summary>BITFIELD sub-operation type.</summary>
public enum BitFieldOpType
{
    Get,
    Set,
    IncrBy
}

/// <summary>A single BITFIELD sub-operation.</summary>
public readonly struct BitFieldOperation
{
    /// <summary>Gets the operation type.</summary>
    public BitFieldOpType Type { get; }

    /// <summary>Gets the encoding (e.g. i8, u4).</summary>
    public string Encoding { get; }

    /// <summary>Gets the bit offset.</summary>
    public long Offset { get; }

    /// <summary>Gets the value for SET / INCRBY.</summary>
    public long? Value { get; }

    /// <summary>Creates a BITFIELD operation.</summary>
    public BitFieldOperation(BitFieldOpType type, string encoding, long offset, long? value = null)
    {
        Type = type;
        Encoding = encoding ?? throw new ArgumentNullException(nameof(encoding));
        Offset = offset;
        Value = value;
    }

    /// <summary>Creates a GET operation.</summary>
    public static BitFieldOperation Get(string encoding, long offset)
        => new(BitFieldOpType.Get, encoding, offset);

    /// <summary>Creates a SET operation.</summary>
    public static BitFieldOperation Set(string encoding, long offset, long value)
        => new(BitFieldOpType.Set, encoding, offset, value);

    /// <summary>Creates an INCRBY operation.</summary>
    public static BitFieldOperation IncrBy(string encoding, long offset, long increment)
        => new(BitFieldOpType.IncrBy, encoding, offset, increment);
}
