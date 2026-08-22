using System.IO;
using System.Text;
using Equinoctial.Redis.Protocol;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class RespReaderResp3Tests
{
    private static RespValue Read(string wire)
    {
        var reader = new RespReader();
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(wire));
        return reader.Read(stream);
    }

    [Fact]
    public void ParsesNullType()
    {
        var value = Read("_\r\n");
        Assert.Equal(RespType.Null, value.Type);
        Assert.True(value.IsNull);
    }

    [Fact]
    public void ParsesNullType_ThenNextValue()
    {
        var reader = new RespReader();
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes("_\r\n+OK\r\n"));
        Assert.True(reader.Read(stream).IsNull);
        Assert.Equal("OK", reader.Read(stream).AsString());
    }

    [Fact]
    public void ParsesBooleanTrue()
    {
        var value = Read("#t\r\n");
        Assert.Equal(RespType.Boolean, value.Type);
        Assert.True(value.AsBoolean());
    }

    [Fact]
    public void ParsesBooleanFalse()
    {
        var value = Read("#f\r\n");
        Assert.Equal(RespType.Boolean, value.Type);
        Assert.False(value.AsBoolean());
    }

    [Fact]
    public void ParsesDouble()
    {
        var value = Read(",3.1415\r\n");
        Assert.Equal(RespType.Double, value.Type);
        Assert.Equal(3.1415, value.AsDouble()!.Value, 4);
    }

    [Fact]
    public void ParsesDoubleInfinity()
    {
        Assert.True(double.IsPositiveInfinity(Read(",inf\r\n").AsDouble()!.Value));
        Assert.True(double.IsNegativeInfinity(Read(",-inf\r\n").AsDouble()!.Value));
    }

    [Fact]
    public void ParsesDoubleNaN()
    {
        Assert.True(double.IsNaN(Read(",nan\r\n").AsDouble()!.Value));
    }

    [Fact]
    public void ParsesBigNumber()
    {
        var value = Read("(3492890328409238509324850943850943825024385\r\n");
        Assert.Equal(RespType.BigNumber, value.Type);
        Assert.Equal("3492890328409238509324850943850943825024385", value.AsString());
    }

    [Fact]
    public void ParsesBlobError()
    {
        var value = Read("!21\r\nSYNTAX invalid syntax\r\n");
        Assert.Equal(RespType.BlobError, value.Type);
        Assert.True(value.IsError);
        Assert.Equal("SYNTAX invalid syntax", value.GetErrorMessage());
        Assert.Throws<RedisException>(() => value.ThrowIfError());
    }

    [Fact]
    public void ParsesVerbatimString()
    {
        var value = Read("=15\r\ntxt:Some string\r\n");
        Assert.Equal(RespType.VerbatimString, value.Type);
        Assert.Equal("Some string", value.AsString());
    }

    [Fact]
    public void ParsesMap()
    {
        var value = Read("%2\r\n+first\r\n:1\r\n+second\r\n:2\r\n");
        Assert.Equal(RespType.Map, value.Type);
        var map = value.AsMap();
        Assert.NotNull(map);
        Assert.Equal(2, map!.Count);
        Assert.Equal(1, map["first"].AsInteger());
        Assert.Equal(2, map["second"].AsInteger());
    }

    [Fact]
    public void ParsesSet()
    {
        var value = Read("~2\r\n+a\r\n+b\r\n");
        Assert.Equal(RespType.Set, value.Type);
        var set = value.AsSet();
        Assert.NotNull(set);
        Assert.Equal(2, set!.Length);
        Assert.Equal("a", set[0].AsString());
        Assert.Equal("b", set[1].AsString());
    }

    [Fact]
    public void ParsesPush()
    {
        var value = Read(">2\r\n+pubsub\r\n+hello\r\n");
        Assert.Equal(RespType.Push, value.Type);
        var push = value.AsArray();
        Assert.NotNull(push);
        Assert.Equal(2, push!.Length);
        Assert.Equal("pubsub", push[0].AsString());
        Assert.Equal("hello", push[1].AsString());
    }

    [Fact]
    public void StillParsesResp2Types()
    {
        Assert.Equal("OK", Read("+OK\r\n").AsString());
        Assert.Equal(42, Read(":42\r\n").AsInteger());
        Assert.Equal("hi", Read("$2\r\nhi\r\n").AsString());
        Assert.True(Read("$-1\r\n").IsNull);
    }
}
