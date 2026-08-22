using Equinoctial.Redis.Protocol;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class RespValueTests
{
    [Fact]
    public void AsString_Error_ReturnsNull()
    {
        var error = RespValue.Error("ERR unknown command");
        Assert.Null(error.AsString());
        Assert.Equal("ERR unknown command", error.GetErrorMessage());
    }

    [Fact]
    public void ThrowIfError_ThrowsRedisException()
    {
        var error = RespValue.Error("ERR boom");
        var ex = Assert.Throws<RedisException>(() => error.ThrowIfError());
        Assert.Equal("ERR boom", ex.Message);
    }

    [Fact]
    public void GetValueOrThrow_OnError_Throws()
    {
        Assert.Throws<RedisException>(() => RespValue.Error("ERR x").GetValueOrThrow());
    }

    [Fact]
    public void AsString_BulkAndSimple_Work()
    {
        Assert.Equal("OK", RespValue.Ok.AsString());
        Assert.Equal("hi", RespValue.BulkString(System.Text.Encoding.UTF8.GetBytes("hi")).AsString());
    }
}
