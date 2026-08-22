using System.Text;
using Equinoctial.Redis.Cluster;
using Equinoctial.Redis.Protocol;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class ClusterRedirectionTests
{
    [Fact]
    public void TryParse_FromErrorRespValue_Moved()
    {
        var value = RespValue.Error("MOVED 3999 127.0.0.1:17001");
        Assert.True(ClusterRedirection.TryParse(value, out var info));
        Assert.Equal(ClusterRedirection.Type.Moved, info.RedirectionType);
        Assert.Equal(3999, info.Slot);
        Assert.Equal("127.0.0.1", info.Host);
        Assert.Equal(17001, info.Port);
    }

    [Fact]
    public void TryParse_FromErrorRespValue_Ask()
    {
        var value = RespValue.Error("ASK 3999 127.0.0.1:17002");
        Assert.True(ClusterRedirection.TryParse(value, out var info));
        Assert.Equal(ClusterRedirection.Type.Ask, info.RedirectionType);
        Assert.Equal(3999, info.Slot);
    }

    [Fact]
    public void TryParse_NonError_ReturnsFalse()
    {
        Assert.False(ClusterRedirection.TryParse(RespValue.Ok, out _));
    }

    [Fact]
    public void TryParse_FromException_Moved()
    {
        var ex = new RedisException("MOVED 100 10.0.0.1:6379");
        Assert.True(ClusterRedirection.TryParse(ex, out var info));
        Assert.Equal(100, info.Slot);
        Assert.Equal("10.0.0.1", info.Host);
    }
}
