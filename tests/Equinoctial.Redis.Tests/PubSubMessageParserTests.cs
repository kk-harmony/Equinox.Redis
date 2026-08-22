using System.Text;
using Equinoctial.Redis.Commands;
using Equinoctial.Redis.Protocol;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class PubSubMessageParserTests
{
    [Fact]
    public void Parse_Message_ReturnsChannelAndPayload()
    {
        var value = RespValue.Array(new[]
        {
            RespValue.BulkString(Encoding.UTF8.GetBytes("message")),
            RespValue.BulkString(Encoding.UTF8.GetBytes("news")),
            RespValue.BulkString(Encoding.UTF8.GetBytes("hello"))
        });

        var parsed = PubSubMessageParser.TryParse(value, out var message);

        Assert.True(parsed);
        Assert.Equal(PubSubMessageKind.Message, message!.Kind);
        Assert.Equal("news", message.Channel);
        Assert.Equal("hello", message.Payload);
        Assert.Null(message.Pattern);
    }

    [Fact]
    public void Parse_PMessage_ReturnsPatternChannelAndPayload()
    {
        var value = RespValue.Array(new[]
        {
            RespValue.BulkString(Encoding.UTF8.GetBytes("pmessage")),
            RespValue.BulkString(Encoding.UTF8.GetBytes("news:*")),
            RespValue.BulkString(Encoding.UTF8.GetBytes("news:sports")),
            RespValue.BulkString(Encoding.UTF8.GetBytes("goal"))
        });

        var parsed = PubSubMessageParser.TryParse(value, out var message);

        Assert.True(parsed);
        Assert.Equal(PubSubMessageKind.PatternMessage, message!.Kind);
        Assert.Equal("news:*", message.Pattern);
        Assert.Equal("news:sports", message.Channel);
        Assert.Equal("goal", message.Payload);
    }

    [Fact]
    public void Parse_Subscribe_ReturnsChannelAndCount()
    {
        var value = RespValue.Array(new[]
        {
            RespValue.BulkString(Encoding.UTF8.GetBytes("subscribe")),
            RespValue.BulkString(Encoding.UTF8.GetBytes("ch1")),
            RespValue.Integer(1)
        });

        var parsed = PubSubMessageParser.TryParse(value, out var message);

        Assert.True(parsed);
        Assert.Equal(PubSubMessageKind.Subscribe, message!.Kind);
        Assert.Equal("ch1", message.Channel);
        Assert.Equal(1, message.SubscriptionCount);
    }

    [Fact]
    public void Parse_Unsubscribe_ReturnsChannelAndCount()
    {
        var value = RespValue.Array(new[]
        {
            RespValue.BulkString(Encoding.UTF8.GetBytes("unsubscribe")),
            RespValue.BulkString(Encoding.UTF8.GetBytes("ch1")),
            RespValue.Integer(0)
        });

        var parsed = PubSubMessageParser.TryParse(value, out var message);

        Assert.True(parsed);
        Assert.Equal(PubSubMessageKind.Unsubscribe, message!.Kind);
        Assert.Equal("ch1", message.Channel);
        Assert.Equal(0, message.SubscriptionCount);
    }

    [Fact]
    public void Parse_PSubscribe_ReturnsPatternAndCount()
    {
        var value = RespValue.Array(new[]
        {
            RespValue.BulkString(Encoding.UTF8.GetBytes("psubscribe")),
            RespValue.BulkString(Encoding.UTF8.GetBytes("foo:*")),
            RespValue.Integer(1)
        });

        var parsed = PubSubMessageParser.TryParse(value, out var message);

        Assert.True(parsed);
        Assert.Equal(PubSubMessageKind.PSubscribe, message!.Kind);
        Assert.Equal("foo:*", message.Pattern);
        Assert.Equal(1, message.SubscriptionCount);
    }

    [Fact]
    public void Parse_NonArray_ReturnsFalse()
    {
        Assert.False(PubSubMessageParser.TryParse(RespValue.Integer(1), out _));
    }

    [Fact]
    public void Parse_UnknownType_ReturnsFalse()
    {
        var value = RespValue.Array(new[]
        {
            RespValue.BulkString(Encoding.UTF8.GetBytes("unknown")),
            RespValue.BulkString(Encoding.UTF8.GetBytes("x"))
        });

        Assert.False(PubSubMessageParser.TryParse(value, out _));
    }
}
