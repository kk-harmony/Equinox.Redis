using System.Text;
using Equinoctial.Redis.Cluster;
using Equinoctial.Redis.Connection;
using Equinoctial.Redis.Sentinel;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class Crc16BinaryTests
{
    [Fact]
    public void GetSlot_BinaryUtf8_MatchesString()
    {
        var key = "user:{abc}:profile";
        var bytes = Encoding.UTF8.GetBytes(key);
        Assert.Equal(Crc16.GetSlot(key), Crc16.GetSlot(bytes));
    }

    [Fact]
    public void GetSlot_BinaryNonUtf8_IsStable()
    {
        var key = new byte[] { 0xFF, 0x00, (byte)'{', 1, 2, 3, (byte)'}', 0x80 };
        var slot1 = Crc16.GetSlot(key);
        var slot2 = Crc16.GetSlot(key);
        Assert.Equal(slot1, slot2);
        Assert.InRange(slot1, 0, 16383);
    }

    [Fact]
    public void ExtractKeyBytes_Set_UsesFirstArg()
    {
        var key = new byte[] { 0x01, 0x02, 0x03 };
        var extracted = ClusterKeyExtractor.ExtractKeyBytes("SET", new[] { key, Encoding.UTF8.GetBytes("v") });
        Assert.Equal(key, extracted);
    }
}

public sealed class SentinelEndpointSettingsTests
{
    [Fact]
    public void Create_PreservesAuthAndTls()
    {
        var source = new ConnectionSettings
        {
            Mode = RedisConnectionMode.Sentinel,
            Password = "secret",
            Username = "user",
            UseSsl = true,
            SslHost = "redis.example",
            SentinelMasterName = "mymaster"
        };

        var created = SentinelEndpointSettings.Create(source, "127.0.0.1", 26379);

        Assert.Equal(RedisConnectionMode.Standalone, created.Mode);
        Assert.Equal("secret", created.Password);
        Assert.Equal("user", created.Username);
        Assert.True(created.UseSsl);
        Assert.Equal("redis.example", created.SslHost);
        Assert.Equal(0, created.Database);
        Assert.Equal("127.0.0.1", created.Host);
        Assert.Equal(26379, created.Port);
    }
}

public sealed class RecordingDiagnostics : Equinoctial.Redis.Diagnostics.IRedisDiagnostics
{
    public int ReconnectCount { get; private set; }
    public int PoolTimeoutCount { get; private set; }

    public void OnRedirect(string type, int slot, string endpoint) { }
    public void OnReconnect(string endpoint, int attempt) => ReconnectCount++;
    public void OnFailover(string masterName, string? newEndpoint) { }
    public void OnPoolTimeout(string endpoint) => PoolTimeoutCount++;
    public void OnError(string context, System.Exception exception) { }
}
