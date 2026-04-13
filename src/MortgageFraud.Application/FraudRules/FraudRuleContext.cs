using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Application.FraudRules;

/// <summary>
/// Immutable context object passed to each fraud rule for evaluation.
/// Contains only defused/hashed PII.
/// </summary>
public sealed record FraudRuleContext(
    string SsnHash,
    string PropertyAddress,
    decimal Income,
    decimal LoanAmount,
    GeoLocation GeoLocation,
    DateTime SubmissionTimestamp);
