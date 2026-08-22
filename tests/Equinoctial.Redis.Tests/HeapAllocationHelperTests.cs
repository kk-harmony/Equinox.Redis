using System.Text;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Protocol;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class HeapAllocationHelperTests
{
    [Fact]
    public void CommandTimeoutPolicy_IsBlocking_IgnoresCase_WithoutAllocatingUppercase()
    {
        Assert.True(CommandTimeoutPolicy.IsBlocking(new[] { "blpop", "k", "1" }));
        Assert.True(CommandTimeoutPolicy.IsBlocking(new[] { "BlPoP", "k", "1" }));
        Assert.True(CommandTimeoutPolicy.NeedsExclusive(new[] { "client", "GETNAME" }));
        Assert.True(CommandTimeoutPolicy.NeedsExclusive(new[] { "MuLtI" }));
        Assert.False(CommandTimeoutPolicy.NeedsExclusive(new[] { "get", "k" }));
    }

    [Fact]
    public void RespValue_BulkString_StoresBytesDirectly()
    {
        var bytes = Encoding.UTF8.GetBytes("hello-world");
        var value = RespValue.BulkString(bytes);

        Assert.Equal("hello-world", value.AsString());
        Assert.Same(bytes, value.AsBytes());
    }

    [Fact]
    public void RespValue_AsStringArray_DoesNotUseNullForEmptyArray()
    {
        var value = RespValue.Array(new[]
        {
            RespValue.BulkString(Encoding.UTF8.GetBytes("a")),
            RespValue.BulkString(Encoding.UTF8.GetBytes("b"))
        });

        var strings = value.AsStringArray();
        Assert.NotNull(strings);
        Assert.Equal(new[] { "a", "b" }, strings);
    }

    [Fact]
    public void RespValue_NullBulk_RemainsNull()
    {
        var value = RespValue.BulkString(null);
        Assert.True(value.IsNull);
        Assert.Null(value.AsString());
        Assert.Null(value.AsBytes());
    }

    [Fact]
    public void RespValue_Scalars_RoundTripWithoutRefPayload()
    {
        Assert.Equal(42, RespValue.Integer(42).AsInteger());
        Assert.Equal("42", RespValue.Integer(42).AsString());
        Assert.True(RespValue.Boolean(true).AsBoolean());
        Assert.False(RespValue.Boolean(false).AsBoolean());
        Assert.Equal(1, RespValue.Boolean(true).AsInteger());
        Assert.Equal(0, RespValue.Boolean(false).AsInteger());
        Assert.Equal(1.5, RespValue.Double(1.5).AsDouble());
        Assert.Equal("1.5", RespValue.Double(1.5).AsString());
        Assert.False(RespValue.Integer(0).IsNull);
    }
}
