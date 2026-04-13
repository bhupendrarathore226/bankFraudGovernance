using FluentAssertions;
using MortgageFraud.Application.FraudRules;
using MortgageFraud.Application.FraudRules.Rules;
using MortgageFraud.Domain.ValueObjects;
using Xunit;

namespace MortgageFraud.UnitTests.FraudRules.Rules;

/// <summary>
/// IncomeAnomalyCheckRule is a pure-computation rule with no repository dependency.
/// Fires when Income / LoanAmount &lt; 0.10 (i.e. income covers less than 10% of loan).
/// RiskContribution = 0.5 (MEDIUM).
/// </summary>
public sealed class IncomeAnomalyCheckRuleTests
{
    private readonly IncomeAnomalyCheckRule _sut = new();

    [Fact]
    public void RuleName_IsIncomeAnomalyCheck()
    {
        _sut.RuleName.Should().Be("IncomeAnomalyCheck");
    }

    // ── 1. Not triggered scenarios ────────────────────────────────────

    [Theory]
    [InlineData(100_000, 200_000)]  // ratio = 0.50 — well above threshold
    [InlineData(20_000,  200_000)]  // ratio = 0.10 — exactly at threshold → NOT triggered (rule is strict <)
    [InlineData(50_000,  10_000)]   // ratio = 5.00 — high earner
    public async Task EvaluateAsync_RatioAtOrAboveThreshold_NotTriggered(decimal income, decimal loanAmount)
    {
        var result = await _sut.EvaluateAsync(BuildContext(income, loanAmount));

        result.Triggered.Should().BeFalse();
        result.RiskContribution.Should().Be(0.0);
    }

    // ── 2. Triggered scenarios ────────────────────────────────────────

    [Theory]
    [InlineData(5_000,  200_000)]   // ratio = 0.025 — clearly below threshold
    [InlineData(19_999, 200_000)]   // ratio ≈ 0.09999 — just below 0.10
    [InlineData(1,      100_000)]   // extreme low income
    public async Task EvaluateAsync_RatioBelowThreshold_TriggeredWithMediumContribution(decimal income, decimal loanAmount)
    {
        var result = await _sut.EvaluateAsync(BuildContext(income, loanAmount));

        result.Triggered.Should().BeTrue();
        result.RiskContribution.Should().Be(0.5);   // MEDIUM contribution
    }

    // ── 3. Edge case: zero loan amount → not triggered (guard) ────────

    [Fact]
    public async Task EvaluateAsync_ZeroLoanAmount_NotTriggered()
    {
        var result = await _sut.EvaluateAsync(BuildContext(income: 50_000m, loanAmount: 0m));

        result.Triggered.Should().BeFalse();
        result.RiskContribution.Should().Be(0.0);
    }

    // ── 4. Triggered detail contains ratio information ─────────────────

    [Fact]
    public async Task EvaluateAsync_WhenTriggered_DetailMentionsRatio()
    {
        var result = await _sut.EvaluateAsync(BuildContext(income: 5_000m, loanAmount: 200_000m));

        result.Triggered.Should().BeTrue();
        result.Detail.Should().NotBeNullOrEmpty();
        result.Detail.Should().Contain("%");   // detail includes formatted ratio
    }

    // ── 5. Synchronous (returns completed task) ───────────────────────

    [Fact]
    public void EvaluateAsync_ReturnsCompletedTask()
    {
        var task = _sut.EvaluateAsync(BuildContext(50_000m, 200_000m));

        task.IsCompleted.Should().BeTrue();
    }

    // ── Helpers ──────────────────────────────────────────────────────

    private static FraudRuleContext BuildContext(decimal income, decimal loanAmount) =>
        new("hash", "123 Main St", income, loanAmount,
            new GeoLocation(0, 0, "US"),
            DateTime.UtcNow);
}
