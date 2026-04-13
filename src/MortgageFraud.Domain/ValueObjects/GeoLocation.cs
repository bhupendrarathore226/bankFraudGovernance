namespace MortgageFraud.Domain.ValueObjects;

/// <summary>
/// Immutable value object representing a geographic coordinate with a resolved country code.
/// Country code is ISO 3166-1 alpha-2 (e.g. "US", "GB").
/// </summary>
public sealed record GeoLocation
{
    public double Latitude { get; }
    public double Longitude { get; }
    public string CountryCode { get; }

    public GeoLocation(double latitude, double longitude, string countryCode)
    {
        if (latitude < -90 || latitude > 90)
            throw new ArgumentOutOfRangeException(nameof(latitude), "Latitude must be between -90 and 90.");
        if (longitude < -180 || longitude > 180)
            throw new ArgumentOutOfRangeException(nameof(longitude), "Longitude must be between -180 and 180.");
        if (string.IsNullOrWhiteSpace(countryCode) || countryCode.Length != 2)
            throw new ArgumentException("Country code must be a 2-character ISO 3166-1 alpha-2 code.", nameof(countryCode));

        Latitude = latitude;
        Longitude = longitude;
        CountryCode = countryCode.ToUpperInvariant();
    }
}
