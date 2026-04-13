using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Application.Scoring;

/// <summary>
/// Computes a combined fraud score.
/// When ML score is available: FinalScore = (rulesScore × 0.40) + (mlScore × 0.60)
/// When ML score is absent:    FinalScore = rulesScore × 1.00  (flagged as PendingMLScore)
/// Thresholds: LOW &lt; 0.3 | MEDIUM 0.3–0.7 | HIGH &gt; 0.7
/// </summary>
public sealed class CombinedRiskScorer : ICombinedRiskScorer
{
    private const double RulesWeight = 0.40;
    private const double MlWeight = 0.60;
    private const double LowThreshold = 0.3;
    private const double HighThreshold = 0.7;

    public FraudDecision Score(RulesEngineResult rulesResult, double? mlScore)
    {
        ArgumentNullException.ThrowIfNull(rulesResult);

        bool mlScorePending = mlScore is null;

        double finalScore = mlScorePending
            ? rulesResult.NormalisedScore
            : (rulesResult.NormalisedScore * RulesWeight) + (mlScore!.Value * MlWeight);

        finalScore = Math.Clamp(finalScore, 0.0, 1.0);

        var riskBand = finalScore switch
        {
            > HighThreshold  => RiskBand.High,
            >= LowThreshold  => RiskBand.Medium,
            _                => RiskBand.Low
        };

        bool requiresManualReview = riskBand == RiskBand.High
            || (riskBand == RiskBand.Medium && mlScorePending);

        var explanation = BuildExplanation(rulesResult, mlScore, finalScore, mlScorePending);

        return new FraudDecision(
            RiskBand: riskBand,
            FinalScore: finalScore,
            Explanation: explanation,
            RequiresManualReview: requiresManualReview,
            IsMlScorePending: mlScorePending);
    }

    private static string BuildExplanation(
        RulesEngineResult rulesResult,
        double? mlScore,
        double finalScore,
        bool mlScorePending)
    {
        var parts = new List<string>
        {
            $"Rules score: {rulesResult.NormalisedScore:F4} (weight {(mlScorePending ? "100%" : $"{RulesWeight:P0}")})."
        };

        if (!mlScorePending)
        {
            parts.Add($"ML score: {mlScore!.Value:F4} (weight {MlWeight:P0}).");
        }
        else
        {
            parts.Add("ML score: not yet available — rules score used at 100% weight.");
        }

        parts.Add($"Final combined score: {finalScore:F4}.");

        if (rulesResult.TriggeredRules.Count > 0)
        {
            var ruleNames = string.Join(", ", rulesResult.TriggeredRules.Select(r => r.RuleName));
            parts.Add($"Triggered rules: [{ruleNames}].");
        }

        return string.Join(" ", parts);
    }
}
