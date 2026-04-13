using System.ComponentModel.DataAnnotations;

namespace MortgageFraud.Contracts.Requests;

/// <summary>
/// Inbound HTTP request model for submitting a new mortgage application.
/// Raw SSN is accepted here and immediately hashed in the controller;
/// it never propagates further into the system.
/// </summary>
public sealed class SubmitApplicationRequest
{
    [Required]
    [MaxLength(100)]
    public string ApplicantId { get; init; } = default!;

    /// <summary>Raw SSN — hashed before storage. Max 11 chars (XXX-XX-XXXX).</summary>
    [Required]
    [MaxLength(11)]
    public string Ssn { get; init; } = default!;

    [Required]
    [MaxLength(200)]
    public string FullName { get; init; } = default!;

    [Range(0.01, double.MaxValue, ErrorMessage = "Income must be positive.")]
    public decimal Income { get; init; }

    [Required]
    [MaxLength(500)]
    public string PropertyAddress { get; init; } = default!;

    [Range(1, double.MaxValue, ErrorMessage = "Loan amount must be positive.")]
    public decimal LoanAmount { get; init; }

    public DateTime SubmissionTimestamp { get; init; } = DateTime.UtcNow;

    [Range(-90.0, 90.0)]
    public double Latitude { get; init; }

    [Range(-180.0, 180.0)]
    public double Longitude { get; init; }

    /// <summary>ISO 3166-1 alpha-2 country code, e.g. "US".</summary>
    [Required]
    [StringLength(2, MinimumLength = 2)]
    public string CountryCode { get; init; } = default!;
}
