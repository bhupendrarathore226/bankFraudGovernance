namespace MortgageFraud.Domain.ValueObjects;

/// <summary>
/// Represents a single fraud rule evaluation result.
/// RiskContribution is a value between 0.0 and 1.0.
/// </summary>
public sealed record RuleResult(
    string RuleName,
    bool Triggered,
    double RiskContribution,
    string? Detail = null);
