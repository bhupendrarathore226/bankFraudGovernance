using FluentAssertions;
using MortgageFraud.Application.Scoring;
using MortgageFraud.Domain.ValueObjects;
using Xunit;

namespace MortgageFraud.UnitTests.Scoring;

/// <summary>
/// Tests for CombinedRiskScorer.
///
/// Scoring formula:
///   ML present : finalScore = (rulesScore × 0.40) + (mlScore × 0.60)
///   ML absent  : finalScore = rulesScore × 1.00
///
/// Thresholds   : &gt; 0.7 = High | &gt;= 0.3 = Medium | &lt; 0.3 = Low
/// RequiresManualReview = High OR (Medium AND mlScorePending)
/// </summary>
public sealed class CombinedRiskScorerTests
{
    private readonly CombinedRiskScorer _sut = new();

    // ── 1. Null guard ─────────────────────────────────────────────────

    [Fact]
    public void Score_NullRulesResult_ThrowsArgumentNullException()
    {
        var act = () => _sut.Score(null!, mlScore: 0.5);

        act.Should().Throw<ArgumentNullException>()
            .WithParameterName("rulesResult");
    }

    // ── 2. ML absent scenarios ────────────────────────────────────────

    [Fact]
    public void Score_MlAbsent_FinalScoreEqualsRulesScore()
    {
        var rulesResult = MakeRulesResult(normalisedScore: 0.6);

        var decision = _sut.Score(rulesResult, mlScore: null);

        decision.FinalScore.Should().BeApproximately(0.6, precision: 1e-9);
        decision.IsMlScorePending.Should().BeTrue();
    }

    [Fact]
    public void Score_MlAbsent_LowRulesScore_LowRiskBand()
    {
        var decision = _sut.Score(MakeRulesResult(0.1), mlScore: null);

        decision.RiskBand.Should().Be(RiskBand.Low);
        decision.FinalScore.Should().BeLessThan(0.3);
    }

    [Fact]
    public void Score_MlAbsent_MediumRulesScore_MediumRiskAndRequiresReview()
    {
        // ML pending + Medium → RequiresManualReview = true
        var decision = _sut.Score(MakeRulesResult(0.5), mlScore: null);

        decision.RiskBand.Should().Be(RiskBand.Medium);
        decision.RequiresManualReview.Should().BeTrue();
        decision.IsMlScorePending.Should().BeTrue();
    }

    [Fact]
    public void Score_MlAbsent_HighRulesScore_HighRiskBand()
    {
        var decision = _sut.Score(MakeRulesResult(0.9), mlScore: null);

        decision.RiskBand.Should().Be(RiskBand.High);
        decision.RequiresManualReview.Should().BeTrue();
    }

    // ── 3. ML present scenarios ───────────────────────────────────────

    [Fact]
    public void Score_MlPresent_FinalScoreIsWeightedCombination()
    {
        // (0.4 × 0.40) + (0.8 × 0.60) = 0.16 + 0.48 = 0.64
        var decision = _sut.Score(MakeRulesResult(0.4), mlScore: 0.8);

        decision.FinalScore.Should().BeApproximately(0.64, precision: 1e-9);
        decision.IsMlScorePending.Should().BeFalse();
    }

    [Fact]
    public void Score_MlPresent_BothLow_LowRiskBand()
    {
        // (0.1 × 0.40) + (0.1 × 0.60) = 0.10 → Low
        var decision = _sut.Score(MakeRulesResult(0.1), mlScore: 0.1);

        decision.RiskBand.Should().Be(RiskBand.Low);
        decision.RequiresManualReview.Should().BeFalse();
    }

    [Fact]
    public void Score_MlPresent_CombinedExceedsHighThreshold_HighRisk()
    {
        // (0.8 × 0.40) + (0.9 × 0.60) = 0.32 + 0.54 = 0.86 → High
        var decision = _sut.Score(MakeRulesResult(0.8), mlScore: 0.9);

        decision.RiskBand.Should().Be(RiskBand.High);
        decision.RequiresManualReview.Should().BeTrue();
    }

    [Fact]
    public void Score_MlPresent_MediumCombined_NoManualReviewRequired()
    {
        // ML present + Medium risk → Manual review NOT required (only required when mlScorePending)
        // (0.5 × 0.40) + (0.4 × 0.60) = 0.20 + 0.24 = 0.44 → Medium
        var decision = _sut.Score(MakeRulesResult(0.5), mlScore: 0.4);

        decision.RiskBand.Should().Be(RiskBand.Medium);
        decision.RequiresManualReview.Should().BeFalse();
    }

    // ── 4. Boundary / threshold cases ────────────────────────────────

    [Theory]
    [InlineData(0.0, RiskBand.Low)]         // exactly 0.0
    [InlineData(0.29, RiskBand.Low)]        // just below 0.3 threshold
    [InlineData(0.3, RiskBand.Medium)]      // exactly 0.3 → Medium (>= 0.3)
    [InlineData(0.7, RiskBand.Medium)]      // exactly 0.7 → still Medium (rule is strictly > 0.7)
    [InlineData(0.71, RiskBand.High)]       // just above 0.7 threshold
    [InlineData(1.0, RiskBand.High)]        // maximum score
    public void Score_MlAbsent_BoundaryScores_CorrectRiskBand(double rulesScore, RiskBand expectedBand)
    {
        var decision = _sut.Score(MakeRulesResult(rulesScore), mlScore: null);

        decision.RiskBand.Should().Be(expectedBand);
    }

    // ── 5. Score is clamped to [0, 1] ─────────────────────────────────

    [Fact]
    public void Score_ExtremeInputValues_FinalScoreClampedToUnitInterval()
    {
        // Even if rulesScore somehow exceeds 1.0 (defensive), final score must be clamped
        var decision = _sut.Score(MakeRulesResult(1.0), mlScore: 1.0);

        decision.FinalScore.Should().BeLessThanOrEqualTo(1.0);
        decision.FinalScore.Should().BeGreaterThanOrEqualTo(0.0);
    }

    // ── 6. Explanation contains relevant values ───────────────────────

    [Fact]
    public void Score_MlPresent_ExplanationContainsBothScores()
    {
        var decision = _sut.Score(MakeRulesResult(0.6), mlScore: 0.7);

        decision.Explanation.Should().Contain("0.6");
        decision.Explanation.Should().Contain("0.7");
    }

    [Fact]
    public void Score_MlAbsent_ExplanationMentionsMlUnavailable()
    {
        var decision = _sut.Score(MakeRulesResult(0.5), mlScore: null);

        decision.Explanation.Should().Contain("100%", because: "rules are weighted at 100% when ML is absent");
    }

    [Fact]
    public void Score_TriggeredRulesPresent_ExplanationContainsRuleNames()
    {
        var triggeredRules = new List<RuleResult>
        {
            new("VelocityCheck",  Triggered: true, RiskContribution: 1.0),
            new("DuplicateSSN",   Triggered: true, RiskContribution: 1.0)
        };
        var rulesResult = new RulesEngineResult(
            OverallRiskBand: RiskBand.High,
            NormalisedScore: 0.9,
            TriggeredRules: triggeredRules);

        var decision = _sut.Score(rulesResult, mlScore: null);

        decision.Explanation.Should().Contain("VelocityCheck");
        decision.Explanation.Should().Contain("DuplicateSSN");
    }

    // ── 7. IsMlScorePending reflects null/non-null mlScore ────────────

    [Theory]
    [InlineData(true)]   // null → pending
    [InlineData(false)]  // non-null → not pending
    public void Score_IsMlScorePending_ReflectsNullMlScore(bool isNull)
    {
        double? ml = isNull ? null : 0.5;

        var decision = _sut.Score(MakeRulesResult(0.4), ml);

        decision.IsMlScorePending.Should().Be(isNull);
    }

    // ── Helpers ──────────────────────────────────────────────────────

    private static RulesEngineResult MakeRulesResult(double normalisedScore)
    {
        var band = normalisedScore switch
        {
            > 0.7  => RiskBand.High,
            > 0.3  => RiskBand.Medium,
            _      => RiskBand.Low
        };
        return new RulesEngineResult(band, normalisedScore, new List<RuleResult>());
    }
}
