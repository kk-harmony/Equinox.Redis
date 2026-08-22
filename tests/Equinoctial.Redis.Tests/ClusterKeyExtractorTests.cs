using Equinoctial.Redis.Cluster;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class ClusterKeyExtractorTests
{
    [Theory]
    [InlineData(new[] { "GET", "mykey" }, "mykey")]
    [InlineData(new[] { "SET", "user:1", "v" }, "user:1")]
    [InlineData(new[] { "DEL", "a", "b" }, "a")]
    [InlineData(new[] { "PING" }, null)]
    public void ExtractKey_SimpleCommands_ReturnsFirstKey(string[] command, string? expected)
    {
        Assert.Equal(expected, ClusterKeyExtractor.ExtractKey(command));
    }

    [Fact]
    public void ExtractKey_Eval_UsesFirstKeyAfterNumkeys()
    {
        var command = new[] { "EVAL", "return 1", "2", "key1", "key2", "arg1" };
        Assert.Equal("key1", ClusterKeyExtractor.ExtractKey(command));
    }

    [Fact]
    public void ExtractKey_Eval_ZeroKeys_ReturnsNull()
    {
        var command = new[] { "EVAL", "return 1", "0" };
        Assert.Null(ClusterKeyExtractor.ExtractKey(command));
    }

    [Fact]
    public void ExtractKeys_Mget_ReturnsAllKeys()
    {
        var keys = ClusterKeyExtractor.ExtractKeys(new[] { "MGET", "a", "b", "c" });
        Assert.Equal(new[] { "a", "b", "c" }, keys);
    }

    [Fact]
    public void AreSameSlot_HashTags_Match()
    {
        Assert.True(ClusterKeyExtractor.AreSameSlot("{user}:profile", "{user}:settings"));
        Assert.False(ClusterKeyExtractor.AreSameSlot("a", "b"));
    }

    [Fact]
    public void ValidateSameSlot_CrossSlot_Throws()
    {
        Assert.Throws<RedisException>(() =>
            ClusterKeyExtractor.ValidateSameSlot(new[] { "MGET", "keyA", "keyB" }));
    }

    [Fact]
    public void ExtractKeys_RenameAndBitopAndStores()
    {
        Assert.Equal(new[] { "a", "b" },
            ClusterKeyExtractor.ExtractKeys(new[] { "RENAME", "a", "b" }));
        Assert.Equal(new[] { "dest", "k1", "k2" },
            ClusterKeyExtractor.ExtractKeys(new[] { "BITOP", "AND", "dest", "k1", "k2" }));
        Assert.Equal(new[] { "out", "a", "b" },
            ClusterKeyExtractor.ExtractKeys(new[] { "SINTERSTORE", "out", "a", "b" }));
        Assert.Equal(new[] { "out", "a", "b" },
            ClusterKeyExtractor.ExtractKeys(new[] { "ZINTERSTORE", "out", "2", "a", "b", "WEIGHTS", "1", "1" }));
        Assert.Equal(new[] { "d", "s" },
            ClusterKeyExtractor.ExtractKeys(new[] { "GEOSEARCHSTORE", "d", "s", "FROMMEMBER", "m", "BYRADIUS", "1", "km" }));
        Assert.Equal(new[] { "dest", "a", "b" },
            ClusterKeyExtractor.ExtractKeys(new[] { "PFMERGE", "dest", "a", "b" }));
        Assert.Equal(new[] { "a", "b" },
            ClusterKeyExtractor.ExtractKeys(new[] { "PFCOUNT", "a", "b" }));
    }

    [Fact]
    public void ValidateSameSlot_LmoveSameHashTag_Ok()
    {
        ClusterKeyExtractor.ValidateSameSlot(new[] { "LMOVE", "{u}:a", "{u}:b", "LEFT", "RIGHT" });
    }
}
