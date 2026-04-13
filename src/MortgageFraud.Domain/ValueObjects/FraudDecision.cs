namespace MortgageFraud.Domain.ValueObjects;

/// <summary>
/// Final, combined fraud decision returned to the caller and persisted.
/// FinalScore is 0.0–1.0; thresholds: LOW &lt; 0.3, MEDIUM 0.3–0.7, HIGH &gt; 0.7.
/// </summary>
public sealed record FraudDecision(
    RiskBand RiskBand,
    double FinalScore,
    string Explanation,
    bool RequiresManualReview,
    bool IsMlScorePending);
