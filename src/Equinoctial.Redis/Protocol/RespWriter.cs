using System;
using System.Buffers;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Equinoctial.Redis.Protocol;

/// <summary>
/// Writes Redis commands in RESP (Redis Serialization Protocol) format.
/// </summary>
public sealed class RespWriter : IDisposable
{
    private static readonly Encoding Utf8 = Encoding.UTF8;

    private byte[] _buffer;
    private int _position;
    private bool _disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="RespWriter"/> class.
    /// </summary>
    /// <param name="initialCapacity">Initial buffer capacity.</param>
    public RespWriter(int initialCapacity = 512)
    {
        _buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
        _position = 0;
    }

    /// <summary>
    /// Builds a Redis command in RESP format.
    /// </summary>
    /// <param name="args">Command arguments (first argument is the command name).</param>
    /// <returns>The command as a byte array.</returns>
    public byte[] BuildCommand(params string[] args)
    {
        EncodeCommand(args);
        return CopyEncoded();
    }

    /// <summary>
    /// Builds a Redis command in RESP format with byte array arguments.
    /// </summary>
    public byte[] BuildCommand(string command, params byte[][] args)
    {
        EncodeCommand(command, args);
        return CopyEncoded();
    }

    /// <summary>
    /// Encodes a command and writes it to <paramref name="stream"/> without allocating a result array.
    /// </summary>
    public void WriteCommand(Stream stream, params string[] args)
    {
        if (stream == null)
            throw new ArgumentNullException(nameof(stream));

        EncodeCommand(args);
        stream.Write(_buffer, 0, _position);
    }

    /// <summary>
    /// Encodes a command and writes it to <paramref name="stream"/> without allocating a result array.
    /// </summary>
    public ValueTask WriteCommandAsync(Stream stream, string[] args, CancellationToken ct = default)
    {
        if (stream == null)
            throw new ArgumentNullException(nameof(stream));

        EncodeCommand(args);
#if NETSTANDARD2_1_OR_GREATER
        return stream.WriteAsync(_buffer.AsMemory(0, _position), ct);
#else
        return new ValueTask(stream.WriteAsync(_buffer, 0, _position, ct));
#endif
    }

    /// <summary>
    /// Encodes a binary-arg command and writes it to <paramref name="stream"/> without allocating a result array.
    /// </summary>
    public ValueTask WriteCommandAsync(Stream stream, string command, byte[][] args, CancellationToken ct = default)
    {
        if (stream == null)
            throw new ArgumentNullException(nameof(stream));

        EncodeCommand(command, args);
#if NETSTANDARD2_1_OR_GREATER
        return stream.WriteAsync(_buffer.AsMemory(0, _position), ct);
#else
        return new ValueTask(stream.WriteAsync(_buffer, 0, _position, ct));
#endif
    }

    private void EncodeCommand(string[] args)
    {
        if (args == null || args.Length == 0)
            throw new ArgumentException("Command must have at least one argument", nameof(args));

        _position = 0;

        WriteByte((byte)'*');
        WriteInteger(args.Length);
        WriteCrlf();

        foreach (var arg in args)
            WriteArgument(arg);
    }

    private void EncodeCommand(string command, byte[][] args)
    {
        if (command == null)
            throw new ArgumentNullException(nameof(command));
        if (args == null)
            throw new ArgumentNullException(nameof(args));

        _position = 0;

        WriteByte((byte)'*');
        WriteInteger(1 + args.Length);
        WriteCrlf();

        WriteArgument(command);

        foreach (var arg in args)
            WriteArgument(arg);
    }

    private byte[] CopyEncoded()
    {
        var result = new byte[_position];
        Buffer.BlockCopy(_buffer, 0, result, 0, _position);
        return result;
    }

    private void WriteArgument(string arg)
    {
        var byteCount = Utf8.GetByteCount(arg);
        
        // ${length}\r\n
        WriteByte((byte)'$');
        WriteInteger(byteCount);
        WriteCrlf();
        
        // {data}\r\n
        EnsureCapacity(byteCount + 2);
        _position += Utf8.GetBytes(arg, 0, arg.Length, _buffer, _position);
        WriteCrlf();
    }

    private void WriteArgument(byte[] arg)
    {
        // ${length}\r\n
        WriteByte((byte)'$');
        WriteInteger(arg.Length);
        WriteCrlf();
        
        // {data}\r\n
        EnsureCapacity(arg.Length + 2);
        Buffer.BlockCopy(arg, 0, _buffer, _position, arg.Length);
        _position += arg.Length;
        WriteCrlf();
    }

    private void WriteByte(byte b)
    {
        EnsureCapacity(1);
        _buffer[_position++] = b;
    }

    private void WriteCrlf()
    {
        EnsureCapacity(2);
        _buffer[_position++] = (byte)'\r';
        _buffer[_position++] = (byte)'\n';
    }

    private void WriteInteger(int value)
    {
        // Handle negative numbers
        if (value < 0)
        {
            WriteByte((byte)'-');
            value = -value;
        }

        // Calculate digits
        if (value == 0)
        {
            WriteByte((byte)'0');
            return;
        }

        // Write digits in reverse, then reverse them
        var startPos = _position;
        while (value > 0)
        {
            EnsureCapacity(1);
            _buffer[_position++] = (byte)('0' + (value % 10));
            value /= 10;
        }

        // Reverse the digits
        var endPos = _position - 1;
        while (startPos < endPos)
        {
            var temp = _buffer[startPos];
            _buffer[startPos] = _buffer[endPos];
            _buffer[endPos] = temp;
            startPos++;
            endPos--;
        }
    }

    private void EnsureCapacity(int additionalBytes)
    {
        if (_position + additionalBytes <= _buffer.Length)
            return;

        var newSize = Math.Max(_buffer.Length * 2, _position + additionalBytes);
        var newBuffer = ArrayPool<byte>.Shared.Rent(newSize);
        Buffer.BlockCopy(_buffer, 0, newBuffer, 0, _position);
        ArrayPool<byte>.Shared.Return(_buffer);
        _buffer = newBuffer;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        ArrayPool<byte>.Shared.Return(_buffer);
        _buffer = Array.Empty<byte>();
    }
}
