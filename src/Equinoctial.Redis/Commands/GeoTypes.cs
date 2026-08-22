using System;

namespace Equinoctial.Redis.Commands;

/// <summary>Distance unit for geo commands.</summary>
public enum GeoUnit
{
    Meters,
    Kilometers,
    Feet,
    Miles
}

/// <summary>A geo entry (longitude, latitude, member).</summary>
public readonly struct GeoEntry
{
    /// <summary>Gets the longitude.</summary>
    public double Longitude { get; }

    /// <summary>Gets the latitude.</summary>
    public double Latitude { get; }

    /// <summary>Gets the member name.</summary>
    public string Member { get; }

    /// <summary>Creates a geo entry.</summary>
    public GeoEntry(double longitude, double latitude, string member)
    {
        Longitude = longitude;
        Latitude = latitude;
        Member = member ?? throw new ArgumentNullException(nameof(member));
    }
}

/// <summary>A geographic position.</summary>
public readonly struct GeoPosition
{
    /// <summary>Gets the longitude.</summary>
    public double Longitude { get; }

    /// <summary>Gets the latitude.</summary>
    public double Latitude { get; }

    /// <summary>Creates a geo position.</summary>
    public GeoPosition(double longitude, double latitude)
    {
        Longitude = longitude;
        Latitude = latitude;
    }
}

/// <summary>A geo search result row.</summary>
public readonly struct GeoSearchResult
{
    /// <summary>Gets the member name.</summary>
    public string Member { get; }

    /// <summary>Gets the distance from the search origin, if requested.</summary>
    public double? Distance { get; }

    /// <summary>Gets the position, if requested.</summary>
    public GeoPosition? Position { get; }

    /// <summary>Gets the geohash integer, if requested.</summary>
    public long? Hash { get; }

    /// <summary>Creates a geo search result.</summary>
    public GeoSearchResult(string member, double? distance = null, GeoPosition? position = null, long? hash = null)
    {
        Member = member ?? throw new ArgumentNullException(nameof(member));
        Distance = distance;
        Position = position;
        Hash = hash;
    }
}

/// <summary>Options for GEOADD.</summary>
public sealed class GeoAddOptions
{
    /// <summary>Only add new elements.</summary>
    public bool NX { get; set; }

    /// <summary>Only update existing elements.</summary>
    public bool XX { get; set; }

    /// <summary>Return the number of changed elements.</summary>
    public bool CH { get; set; }
}

/// <summary>Query parameters for GEOSEARCH / GEOSEARCHSTORE.</summary>
public sealed class GeoSearchQuery
{
    /// <summary>Search from an existing member.</summary>
    public string? FromMember { get; set; }

    /// <summary>Search from longitude/latitude.</summary>
    public (double Lon, double Lat)? FromLonLat { get; set; }

    /// <summary>Circular search area.</summary>
    public (double Radius, GeoUnit Unit)? ByRadius { get; set; }

    /// <summary>Box search area.</summary>
    public (double Width, double Height, GeoUnit Unit)? ByBox { get; set; }

    /// <summary>Sort ascending (nearest first). Default true.</summary>
    public bool Ascending { get; set; } = true;

    /// <summary>Limit number of results.</summary>
    public int? Count { get; set; }

    /// <summary>Stop after finding Count matches (ANY).</summary>
    public bool Any { get; set; }

    /// <summary>Include coordinates in results.</summary>
    public bool WithCoord { get; set; }

    /// <summary>Include distance in results.</summary>
    public bool WithDist { get; set; }

    /// <summary>Include geohash in results.</summary>
    public bool WithHash { get; set; }
}
