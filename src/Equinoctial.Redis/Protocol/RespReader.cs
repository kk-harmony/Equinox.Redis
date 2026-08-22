using System;
using System.Buffers;
using System.Buffers.Text;
using System.Globalization;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Protocol;

/// <summary>
/// Reads Redis responses in RESP2 / RESP3 format.
/// Completes synchronously from the read buffer when a full value is already buffered.
/// </summary>
public sealed class RespReader : IDisposable
{
    private const int DefaultBufferSize = 4096;

    private static readonly Encoding Utf8 = Encoding.UTF8;
    private readonly int _maxLineLength;
    private byte[] _readBuffer;
    private int _readOffset;
    private int _readCount;
    private byte[] _lineBuffer;
    private int _lineLength;
    private bool _disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="RespReader"/> class.
    /// </summary>
    public RespReader(int maxLineLength = 64 * 1024, int bufferSize = DefaultBufferSize)
    {
        _maxLineLength = maxLineLength;
        _readBuffer = ArrayPool<byte>.Shared.Rent(Math.Max(256, bufferSize));
        _lineBuffer = ArrayPool<byte>.Shared.Rent(256);
    }

    /// <summary>Reads a RESP value from the stream.</summary>
    public ValueTask<RespValue> ReadAsync(Stream stream, CancellationToken ct = default)
    {
        if (TryReadFromBuffer(out var value))
            return new ValueTask<RespValue>(value);

        return ReadSlowAsync(stream, ct);
    }

    /// <summary>Reads a RESP value synchronously.</summary>
    public RespValue Read(Stream stream)
    {
        while (true)
        {
            if (TryReadFromBuffer(out var value))
                return value;

            FillBuffer(stream);
        }
    }

    private async ValueTask<RespValue> ReadSlowAsync(Stream stream, CancellationToken ct)
    {
        while (true)
        {
            if (TryReadFromBuffer(out var value))
                return value;

            await FillBufferAsync(stream, ct).ConfigureAwait(false);
        }
    }

    private bool TryReadFromBuffer(out RespValue value)
    {
        var start = _readOffset;
        try
        {
            if (!TryReadByte(out var prefix))
            {
                value = default;
                return false;
            }

            if (!TryReadWithPrefix(prefix, out value))
            {
                _readOffset = start;
                return false;
            }

            return true;
        }
        catch
        {
            _readOffset = start;
            throw;
        }
    }

    private bool TryReadWithPrefix(byte prefix, out RespValue value)
    {
        switch (prefix)
        {
            case (byte)'+':
                if (!TryReadLineAsString(out var simple))
                {
                    value = default;
                    return false;
                }
                value = RespValue.SimpleString(simple);
                return true;
            case (byte)'-':
                if (!TryReadLineAsString(out var error))
                {
                    value = default;
                    return false;
                }
                value = RespValue.Error(error);
                return true;
            case (byte)':':
                if (!TryReadIntegerLine(out var integer))
                {
                    value = default;
                    return false;
                }
                value = RespValue.Integer(integer);
                return true;
            case (byte)'$':
                return TryReadBulkString(out value);
            case (byte)'*':
                return TryReadAggregate(RespType.Array, out value);
            case (byte)'_':
                if (!TrySkipLine())
                {
                    value = default;
                    return false;
                }
                value = RespValue.Null;
                return true;
            case (byte)'#':
                if (!TryReadLineAsString(out var booleanLine))
                {
                    value = default;
                    return false;
                }
                value = ParseBoolean(booleanLine);
                return true;
            case (byte)',':
                if (!TryReadLineAsString(out var doubleLine))
                {
                    value = default;
                    return false;
                }
                value = ParseDouble(doubleLine);
                return true;
            case (byte)'(':
                if (!TryReadLineAsString(out var bigNumber))
                {
                    value = default;
                    return false;
                }
                value = RespValue.BigNumber(bigNumber);
                return true;
            case (byte)'!':
                return TryReadBlobError(out value);
            case (byte)'=':
                return TryReadVerbatimString(out value);
            case (byte)'%':
                return TryReadMap(out value);
            case (byte)'~':
                return TryReadAggregate(RespType.Set, out value);
            case (byte)'>':
                return TryReadAggregate(RespType.Push, out value);
            default:
                throw new RedisProtocolException($"Unknown RESP prefix: '{(char)prefix}' (0x{prefix:X2})");
        }
    }

    private static RespValue ParseBoolean(string line) => line switch
    {
        "t" => RespValue.Boolean(true),
        "f" => RespValue.Boolean(false),
        _ => throw new RedisProtocolException($"Invalid boolean value: {line}")
    };

    private static RespValue ParseDouble(string line)
    {
        if (string.Equals(line, "inf", StringComparison.OrdinalIgnoreCase))
            return RespValue.Double(double.PositiveInfinity);
        if (string.Equals(line, "-inf", StringComparison.OrdinalIgnoreCase))
            return RespValue.Double(double.NegativeInfinity);
        if (string.Equals(line, "nan", StringComparison.OrdinalIgnoreCase))
            return RespValue.Double(double.NaN);

        return RespValue.Double(double.Parse(line, CultureInfo.InvariantCulture));
    }

    private bool TryReadBlobError(out RespValue value)
    {
        if (!TryReadLength(out var length))
        {
            value = default;
            return false;
        }

        if (length < 0)
            throw new RedisProtocolException($"Invalid blob error length: {length}");

        if (!TryReadExact(length, out var data))
        {
            value = default;
            return false;
        }

        value = RespValue.BlobError(Utf8.GetString(data));
        return true;
    }

    private bool TryReadVerbatimString(out RespValue value)
    {
        if (!TryReadLength(out var length) || length < 0)
        {
            value = default;
            return false;
        }

        if (!TryReadExact(length, out var data))
        {
            value = default;
            return false;
        }

        value = RespValue.VerbatimString(ParseVerbatimPayload(data));
        return true;
    }

    private static string ParseVerbatimPayload(byte[] data)
    {
        var text = Utf8.GetString(data);
        var colon = text.IndexOf(':');
        return colon >= 0 && colon + 1 <= text.Length ? text.Substring(colon + 1) : text;
    }

    private bool TryReadMap(out RespValue value)
    {
        if (!TryReadCount(out var count))
        {
            value = default;
            return false;
        }

        if (count < 0)
        {
            value = RespValue.Null;
            return true;
        }

        var pairs = new RespValue[count * 2];
        for (var i = 0; i < pairs.Length; i++)
        {
            if (!TryReadFromBuffer(out pairs[i]))
            {
                value = default;
                return false;
            }
        }

        value = RespValue.Map(pairs);
        return true;
    }

    private bool TryReadAggregate(RespType type, out RespValue value)
    {
        if (!TryReadCount(out var count))
        {
            value = default;
            return false;
        }

        if (count == -1)
        {
            value = RespValue.Null;
            return true;
        }

        if (count < 0)
            throw new RedisProtocolException($"Invalid aggregate count: {count}");

        var items = new RespValue[count];
        for (var i = 0; i < count; i++)
        {
            if (!TryReadFromBuffer(out items[i]))
            {
                value = default;
                return false;
            }
        }

        value = type switch
        {
            RespType.Set => RespValue.Set(items),
            RespType.Push => RespValue.Push(items),
            _ => RespValue.Array(items)
        };
        return true;
    }

    private bool TryReadBulkString(out RespValue value)
    {
        if (!TryReadLength(out var length))
        {
            value = default;
            return false;
        }

        if (length == -1)
        {
            value = RespValue.Null;
            return true;
        }

        if (!TryReadExact(length, out var data))
        {
            value = default;
            return false;
        }

        value = RespValue.BulkString(data);
        return true;
    }

    private bool TryReadLength(out int length)
    {
        if (!TryReadIntegerLine(out var parsed))
        {
            length = 0;
            return false;
        }

        if (parsed < -1 || parsed > int.MaxValue)
            throw new RedisProtocolException($"Invalid length: {parsed}");

        length = (int)parsed;
        return true;
    }

    private bool TryReadCount(out int count)
    {
        if (!TryReadIntegerLine(out var parsed))
        {
            count = 0;
            return false;
        }

        if (parsed < -1 || parsed > int.MaxValue)
            throw new RedisProtocolException($"Invalid aggregate count: {parsed}");

        count = (int)parsed;
        return true;
    }

    private bool TryReadIntegerLine(out long value)
    {
        if (!TryReadLineBytes(out var span))
        {
            value = 0;
            return false;
        }

        if (!Utf8Parser.TryParse(span, out value, out var consumed) || consumed != span.Length)
            throw new RedisProtocolException($"Invalid integer: {Utf8.GetString(_lineBuffer, 0, _lineLength)}");

        return true;
    }

    private bool TryReadExact(int length, out byte[] data)
    {
        if (length < 0)
            throw new RedisProtocolException($"Invalid length: {length}");

        // body + CRLF must be present
        if (_readCount - _readOffset < length + 2)
        {
            data = Array.Empty<byte>();
            return false;
        }

        data = new byte[length];
        Buffer.BlockCopy(_readBuffer, _readOffset, data, 0, length);
        _readOffset += length;

        if (_readBuffer[_readOffset++] != (byte)'\r' || _readBuffer[_readOffset++] != (byte)'\n')
            throw new RedisProtocolException("Expected CRLF after bulk string");

        return true;
    }

    private bool TryReadByte(out byte value)
    {
        if (_readOffset >= _readCount)
        {
            value = 0;
            return false;
        }

        value = _readBuffer[_readOffset++];
        return true;
    }

    private bool TrySkipLine()
    {
        var startOffset = _readOffset;
        while (true)
        {
            if (_readOffset >= _readCount)
            {
                _readOffset = startOffset;
                return false;
            }

            var b = _readBuffer[_readOffset++];
            if (b == (byte)'\r')
            {
                if (_readOffset >= _readCount)
                {
                    _readOffset = startOffset;
                    return false;
                }

                if (_readBuffer[_readOffset++] != (byte)'\n')
                    throw new RedisProtocolException("Expected LF after CR");
                return true;
            }
        }
    }

    private bool TryReadLineAsString(out string line)
    {
        if (!TryReadLineBytes(out var span))
        {
            line = null!;
            return false;
        }

        line = Utf8.GetString(_lineBuffer, 0, _lineLength);
        return true;
    }

    private bool TryReadLineBytes(out ReadOnlySpan<byte> span)
    {
        _lineLength = 0;
        var startOffset = _readOffset;

        while (true)
        {
            if (_readOffset >= _readCount)
            {
                _readOffset = startOffset;
                span = default;
                return false;
            }

            var b = _readBuffer[_readOffset++];
            if (b == (byte)'\r')
            {
                if (_readOffset >= _readCount)
                {
                    _readOffset = startOffset;
                    span = default;
                    return false;
                }

                var n = _readBuffer[_readOffset++];
                if (n != (byte)'\n')
                    throw new RedisProtocolException("Expected LF after CR");

                span = new ReadOnlySpan<byte>(_lineBuffer, 0, _lineLength);
                return true;
            }

            AppendLineByte(b);
        }
    }

    private void AppendLineByte(byte b)
    {
        if (_lineLength >= _maxLineLength)
            throw new RedisProtocolException($"Line exceeds maximum length of {_maxLineLength}");

        if (_lineLength >= _lineBuffer.Length)
        {
            var newBuffer = ArrayPool<byte>.Shared.Rent(_lineBuffer.Length * 2);
            Buffer.BlockCopy(_lineBuffer, 0, newBuffer, 0, _lineLength);
            ArrayPool<byte>.Shared.Return(_lineBuffer);
            _lineBuffer = newBuffer;
        }

        _lineBuffer[_lineLength++] = b;
    }

    private async ValueTask FillBufferAsync(Stream stream, CancellationToken ct)
    {
        if (_readOffset < _readCount)
        {
            // Compact remaining bytes to the front before reading more.
            var remaining = _readCount - _readOffset;
            Buffer.BlockCopy(_readBuffer, _readOffset, _readBuffer, 0, remaining);
            _readOffset = 0;
            _readCount = remaining;
        }
        else
        {
            _readOffset = 0;
            _readCount = 0;
        }

        var space = _readBuffer.Length - _readCount;
        if (space == 0)
        {
            var newBuffer = ArrayPool<byte>.Shared.Rent(_readBuffer.Length * 2);
            Buffer.BlockCopy(_readBuffer, 0, newBuffer, 0, _readCount);
            ArrayPool<byte>.Shared.Return(_readBuffer);
            _readBuffer = newBuffer;
            space = _readBuffer.Length - _readCount;
        }

#if NETSTANDARD2_1_OR_GREATER
        var read = await stream.ReadAsync(_readBuffer.AsMemory(_readCount, space), ct).ConfigureAwait(false);
#else
        var read = await stream.ReadAsync(_readBuffer, _readCount, space, ct).ConfigureAwait(false);
#endif
        if (read == 0)
            throw new RedisConnectionException("Connection closed by server");

        _readCount += read;
    }

    private void FillBuffer(Stream stream)
    {
        if (_readOffset < _readCount)
        {
            var remaining = _readCount - _readOffset;
            Buffer.BlockCopy(_readBuffer, _readOffset, _readBuffer, 0, remaining);
            _readOffset = 0;
            _readCount = remaining;
        }
        else
        {
            _readOffset = 0;
            _readCount = 0;
        }

        var space = _readBuffer.Length - _readCount;
        if (space == 0)
        {
            var newBuffer = ArrayPool<byte>.Shared.Rent(_readBuffer.Length * 2);
            Buffer.BlockCopy(_readBuffer, 0, newBuffer, 0, _readCount);
            ArrayPool<byte>.Shared.Return(_readBuffer);
            _readBuffer = newBuffer;
            space = _readBuffer.Length - _readCount;
        }

        var read = stream.Read(_readBuffer, _readCount, space);
        if (read == 0)
            throw new RedisConnectionException("Connection closed by server");

        _readCount += read;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        ArrayPool<byte>.Shared.Return(_readBuffer);
        ArrayPool<byte>.Shared.Return(_lineBuffer);
        _readBuffer = Array.Empty<byte>();
        _lineBuffer = Array.Empty<byte>();
    }
}
