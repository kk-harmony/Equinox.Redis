using System.IO;
using System.Text;
using Equinoctial.Redis.Protocol;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class RespReaderAllocationPathTests
{
    [Fact]
    public void Read_IntegerAndBulk_FromSingleBuffer()
    {
        using var reader = new RespReader();
        var payload = Encoding.UTF8.GetBytes(":42\r\n$5\r\nhello\r\n");
        using var stream = new MemoryStream(payload);

        var integer = reader.Read(stream);
        Assert.Equal(42, integer.AsInteger());

        var bulk = reader.Read(stream);
        Assert.Equal("hello", bulk.AsString());
        Assert.Equal(Encoding.UTF8.GetBytes("hello"), bulk.AsBytes());
    }

    [Fact]
    public async System.Threading.Tasks.Task ReadAsync_CompletesFromBufferWithoutExtraFill()
    {
        using var reader = new RespReader();
        var payload = Encoding.UTF8.GetBytes("+PONG\r\n$3\r\nfoo\r\n");
        using var stream = new MemoryStream(payload);

        var pong = await reader.ReadAsync(stream);
        Assert.Equal("PONG", pong.AsString());

        var bulk = await reader.ReadAsync(stream);
        Assert.Equal("foo", bulk.AsString());
    }
}
