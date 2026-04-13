using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using MortgageFraud.Application.FraudRules;
using MortgageFraud.Domain.ValueObjects;
using Xunit;

namespace MortgageFraud.UnitTests.FraudRules;

public sealed class RealTimeFraudRulesEngineTests
{
    // Scoring formula: normalisedScore = SUM(triggeredContributions) / totalRuleCount
    // Thresholds: > 0.7 = High | > 0.3 = Medium | else = Low

    private static readonly FraudRuleContext DefaultContext = new(
        SsnHash: "abc123hash",
        PropertyAddress: "123 Main St, Springfield",
        Income: 80_000m,
        LoanAmount: 400_000m,
        GeoLocation: new GeoLocation(40.7128, -74.0060, "US"),
        SubmissionTimestamp: new DateTime(2026, 4, 12, 10, 0, 0, DateTimeKind.Utc));

    // ── 1. No rules registered ───────────────────────────────────────

    [Fact]
    public async Task EvaluateAsync_NoRules_ReturnsLowRiskWithZeroScore()
    {
        var sut = CreateEngine(rules: Array.Empty<IFraudRule>());

        var result = await sut.EvaluateAsync(DefaultContext);

        result.NormalisedScore.Should().Be(0.0);
        result.OverallRiskBand.Should().Be(RiskBand.Low);
        result.TriggeredRules.Should().BeEmpty();
    }

    // ── 2. All rules pass (not triggered) ────────────────────────────

    [Fact]
    public async Task EvaluateAsync_AllRulesNotTriggered_ReturnsLowRisk()
    {
        var rule1 = BuildRule("Rule1", triggered: false, contribution: 0.0);
        var rule2 = BuildRule("Rule2", triggered: false, contribution: 0.0);
        var sut = CreateEngine(rule1, rule2);

        var result = await sut.EvaluateAsync(DefaultContext);

        result.NormalisedScore.Should().Be(0.0);
        result.OverallRiskBand.Should().Be(RiskBand.Low);
        result.TriggeredRules.Should().BeEmpty();
    }

    // ── 3. Single high-contribution rule triggered ───────────────────

    [Fact]
    public async Task EvaluateAsync_OneOfThreeRulesTriggered_CorrectNormalisedScore()
    {
        // 1 rule triggered (contribution 1.0) out of 3 total → score = 1.0/3 ≈ 0.333 → Medium
        var rule1 = BuildRule("VelocityCheck",    triggered: true,  contribution: 1.0);
        var rule2 = BuildRule("DuplicateSSN",     triggered: false, contribution: 0.0);
        var rule3 = BuildRule("IncomeAnomaly",    triggered: false, contribution: 0.0);
        var sut = CreateEngine(rule1, rule2, rule3);

        var result = await sut.EvaluateAsync(DefaultContext);

        result.NormalisedScore.Should().BeApproximately(1.0 / 3.0, precision: 1e-9);
        result.OverallRiskBand.Should().Be(RiskBand.Medium);
        result.TriggeredRules.Should().HaveCount(1);
        result.TriggeredRules[0].RuleName.Should().Be("VelocityCheck");
    }

    // ── 4. Multiple rules triggered → High risk ──────────────────────

    [Fact]
    public async Task EvaluateAsync_MultipleRulesTriggered_HighRisk()
    {
        // 3 rules triggered (1.0+1.0+1.0) out of 3 → score = 1.0 → High
        var rule1 = BuildRule("VelocityCheck",  triggered: true, contribution: 1.0);
        var rule2 = BuildRule("DuplicateSSN",   triggered: true, contribution: 1.0);
        var rule3 = BuildRule("GeoAnomaly",     triggered: true, contribution: 1.0);
        var sut = CreateEngine(rule1, rule2, rule3);

        var result = await sut.EvaluateAsync(DefaultContext);

        result.NormalisedScore.Should().BeApproximately(1.0, precision: 1e-9);
        result.OverallRiskBand.Should().Be(RiskBand.High);
        result.TriggeredRules.Should().HaveCount(3);
    }

    // ── 5. Medium contribution rule → score just above 0.3 threshold ─

    [Fact]
    public async Task EvaluateAsync_MediumContributionRule_MediumRiskBand()
    {
        // 1 rule triggered (contribution 0.5) out of 1 → score = 0.5 → Medium
        var rule1 = BuildRule("IncomeAnomaly", triggered: true, contribution: 0.5);
        var sut = CreateEngine(rule1);

        var result = await sut.EvaluateAsync(DefaultContext);

        result.NormalisedScore.Should().BeApproximately(0.5, precision: 1e-9);
        result.OverallRiskBand.Should().Be(RiskBand.Medium);
    }

    // ── 6. Rule that throws is treated as not-triggered (fail-open) ──

    [Fact]
    public async Task EvaluateAsync_RuleThrows_TreatedAsNotTriggered()
    {
        var faultingRule = new Mock<IFraudRule>();
        faultingRule.Setup(r => r.RuleName).Returns("BrokenRule");
        faultingRule
            .Setup(r => r.EvaluateAsync(It.IsAny<FraudRuleContext>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("Simulated rule failure"));

        var healthyRule = BuildRule("HealthyRule", triggered: true, contribution: 1.0);

        var sut = CreateEngine(faultingRule.Object, healthyRule);

        var result = await sut.EvaluateAsync(DefaultContext);

        // Faulting rule counts in denominator (2 rules total) but 0 contribution
        // Healthy rule contributes 1.0 → score = 1.0/2 = 0.5 → Medium
        result.NormalisedScore.Should().BeApproximately(0.5, precision: 1e-9);
        result.TriggeredRules.Should().HaveCount(1);
        result.TriggeredRules[0].RuleName.Should().Be("HealthyRule");
    }

    // ── 7. Cancellation token is forwarded to each rule ──────────────

    [Fact]
    public async Task EvaluateAsync_PassesCancellationTokenToEachRule()
    {
        using var cts = new CancellationTokenSource();
        var rule = new Mock<IFraudRule>();
        rule.Setup(r => r.RuleName).Returns("Rule");
        rule.Setup(r => r.EvaluateAsync(It.IsAny<FraudRuleContext>(), cts.Token))
            .ReturnsAsync(new RuleResult("Rule", Triggered: false, RiskContribution: 0.0));

        var sut = CreateEngine(rule.Object);

        await sut.EvaluateAsync(DefaultContext, cts.Token);

        rule.Verify(
            r => r.EvaluateAsync(It.IsAny<FraudRuleContext>(), cts.Token),
            Times.Once);
    }

    // ── 8. TriggeredRules only contains triggered results ─────────────

    [Fact]
    public async Task EvaluateAsync_ReturnsOnlyTriggeredRulesInResult()
    {
        var triggered    = BuildRule("TriggerMe",  triggered: true,  contribution: 1.0);
        var notTriggered = BuildRule("PassRule",   triggered: false, contribution: 0.0);
        var sut = CreateEngine(triggered, notTriggered);

        var result = await sut.EvaluateAsync(DefaultContext);

        result.TriggeredRules.Should().ContainSingle()
            .Which.RuleName.Should().Be("TriggerMe");
    }

    // ── Helpers ──────────────────────────────────────────────────────

    private static RealTimeFraudRulesEngine CreateEngine(params IFraudRule[] rules)
        => CreateEngine((IEnumerable<IFraudRule>)rules);

    private static RealTimeFraudRulesEngine CreateEngine(IEnumerable<IFraudRule> rules)
        => new(rules, NullLogger<RealTimeFraudRulesEngine>.Instance);

    private static IFraudRule BuildRule(string name, bool triggered, double contribution)
    {
        var mock = new Mock<IFraudRule>();
        mock.Setup(r => r.RuleName).Returns(name);
        mock.Setup(r => r.EvaluateAsync(It.IsAny<FraudRuleContext>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new RuleResult(name, Triggered: triggered, RiskContribution: contribution));
        return mock.Object;
    }
}
