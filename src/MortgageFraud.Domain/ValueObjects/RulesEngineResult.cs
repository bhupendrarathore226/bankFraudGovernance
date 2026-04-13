namespace MortgageFraud.Domain.ValueObjects;

/// <summary>
/// Aggregated result from the real-time fraud rules engine.
/// NormalisedScore is the weighted average risk contribution across all triggered rules (0.0–1.0).
/// </summary>
public sealed record RulesEngineResult(
    RiskBand OverallRiskBand,
    double NormalisedScore,
    IReadOnlyList<RuleResult> TriggeredRules);
