using MediatR;
using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Application.Commands;

/// <summary>MediatR command for submitting a new mortgage application through the fraud detection pipeline.</summary>
public sealed record SubmitMortgageApplicationCommand(
    string ApplicantId,
    string SsnHash,   // Already HMAC-SHA256 hashed by the controller — raw SSN must never reach here
    string FullName,
    decimal Income,
    string PropertyAddress,
    decimal LoanAmount,
    DateTime SubmissionTimestamp,
    GeoLocation GeoLocation) : IRequest<SubmitMortgageApplicationResult>;

public sealed record SubmitMortgageApplicationResult(
    Guid ApplicationId,
    FraudDecision Decision);
