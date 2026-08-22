using System;
using Equinoctial.Redis.Connection;
using Xunit;

namespace Equinoctial.Redis.Tests;

public sealed class ConnectionSettingsPoolOptionsTests
{
    [Fact]
    public void Parse_ClusterMaxPoolSize_And_IdleConnectionTimeout()
    {
        var settings = ConnectionSettings.Parse(
            "host=localhost;port=6379;clustermaxpoolsize=6;idleconnectiontimeout=15000;enablemultiplexing=false;multiplexconnectioncount=2");

        Assert.Equal(6, settings.ClusterMaxPoolSize);
        Assert.Equal(TimeSpan.FromMilliseconds(15000), settings.IdleConnectionTimeout);
        Assert.False(settings.EnableMultiplexing);
        Assert.Equal(2, settings.MultiplexConnectionCount);
    }

    [Fact]
    public void Clone_PreservesPoolOptions()
    {
        var original = new ConnectionSettings
        {
            MaxPoolSize = 12,
            MinPoolSize = 2,
            ClusterMaxPoolSize = 5,
            IdleConnectionTimeout = TimeSpan.FromSeconds(45),
            EnableMultiplexing = false,
            MultiplexConnectionCount = 3
        };

        var clone = original.Clone();

        Assert.Equal(12, clone.MaxPoolSize);
        Assert.Equal(2, clone.MinPoolSize);
        Assert.Equal(5, clone.ClusterMaxPoolSize);
        Assert.Equal(TimeSpan.FromSeconds(45), clone.IdleConnectionTimeout);
        Assert.False(clone.EnableMultiplexing);
        Assert.Equal(3, clone.MultiplexConnectionCount);
    }

    [Fact]
    public void Defaults_ClusterMaxPoolSize_And_IdleTimeout()
    {
        var settings = new ConnectionSettings();
        Assert.Equal(4, settings.ClusterMaxPoolSize);
        Assert.Equal(TimeSpan.FromMinutes(1), settings.IdleConnectionTimeout);
        Assert.True(settings.EnableMultiplexing);
        Assert.Equal(2, settings.MultiplexConnectionCount);
    }
}
