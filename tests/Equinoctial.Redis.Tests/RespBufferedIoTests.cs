using System;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using Equinoctial.Redis.Protocol;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class RespBufferedIoTests
{
    [Fact]
    public void RespReader_SmallBuffer_ParsesMultipleValues()
    {
        var wire = "+OK\r\n:42\r\n$5\r\nhello\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n";
        using var reader = new RespReader(bufferSize: 8);
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(wire));

        Assert.Equal("OK", reader.Read(stream).AsString());
        Assert.Equal(42, reader.Read(stream).AsInteger());
        Assert.Equal("hello", reader.Read(stream).AsString());
        var array = reader.Read(stream).AsArray()!;
        Assert.Equal(2, array.Length);
        Assert.Equal("a", array[0].AsString());
        Assert.Equal("b", array[1].AsString());
    }

    [Fact]
    public async Task RespReader_SmallBuffer_ParsesAsyncPipelineStyle()
    {
        var wire = "+PONG\r\n+OK\r\n$3\r\nfoo\r\n";
        using var reader = new RespReader(bufferSize: 4);
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(wire));

        Assert.Equal("PONG", (await reader.ReadAsync(stream)).AsString());
        Assert.Equal("OK", (await reader.ReadAsync(stream)).AsString());
        Assert.Equal("foo", (await reader.ReadAsync(stream)).AsString());
    }

    [Fact]
    public void RespWriter_WriteCommand_MatchesBuildCommand()
    {
        using var writer = new RespWriter();
        var built = writer.BuildCommand("SET", "key", "value");

        using var stream = new MemoryStream();
        writer.WriteCommand(stream, "SET", "key", "value");

        Assert.Equal(built, stream.ToArray());
    }

    [Fact]
    public async Task RespWriter_WriteCommandAsync_MatchesBuildCommand()
    {
        using var writer = new RespWriter();
        var built = writer.BuildCommand("MGET", "a", "b");

        using var stream = new MemoryStream();
        await writer.WriteCommandAsync(stream, new[] { "MGET", "a", "b" });

        Assert.Equal(built, stream.ToArray());
    }

    [Fact]
    public async Task RespWriter_WriteCommandAsync_BinaryArgs_MatchesBuildCommand()
    {
        using var writer = new RespWriter();
        var args = new[] { Encoding.UTF8.GetBytes("bin"), new byte[] { 0, 1, 2 } };
        var built = writer.BuildCommand("SET", args);

        using var stream = new MemoryStream();
        await writer.WriteCommandAsync(stream, "SET", args);

        Assert.Equal(built, stream.ToArray());
    }
}
