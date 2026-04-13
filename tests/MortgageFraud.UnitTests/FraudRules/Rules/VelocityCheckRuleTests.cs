using FluentAssertions;
using Moq;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Application.FraudRules;
using MortgageFraud.Application.FraudRules.Rules;
using MortgageFraud.Domain.ValueObjects;
using Xunit;

namespace MortgageFraud.UnitTests.FraudRules.Rules;

public sealed class VelocityCheckRuleTests
{
    private readonly Mock<IMortgageApplicationRepository> _repositoryMock = new();
    private readonly VelocityCheckRule _sut;

    // VelocityCheck fires when count > 3 within the last 10 minutes
    private const int Threshold = 3;
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(10);

    public VelocityCheckRuleTests()
    {
        _sut = new VelocityCheckRule(_repositoryMock.Object);
    }

    [Fact]
    public void RuleName_IsVelocityCheck()
    {
        _sut.RuleName.Should().Be("VelocityCheck");
    }

    [Fact]
    public async Task EvaluateAsync_CountBelowThreshold_NotTriggered()
    {
        SetupCount(Threshold - 1);

        var result = await _sut.EvaluateAsync(BuildContext());

        result.Triggered.Should().BeFalse();
        result.RiskContribution.Should().Be(0.0);
    }

    [Fact]
    public async Task EvaluateAsync_CountAtThreshold_NotTriggered()
    {
        // Rule fires on STRICTLY GREATER than threshold
        SetupCount(Threshold);

        var result = await _sut.EvaluateAsync(BuildContext());

        result.Triggered.Should().BeFalse();
    }

    [Fact]
    public async Task EvaluateAsync_CountAboveThreshold_Triggered()
    {
        SetupCount(Threshold + 1);

        var result = await _sut.EvaluateAsync(BuildContext());

        result.Triggered.Should().BeTrue();
        result.RiskContribution.Should().Be(1.0);
    }

    [Fact]
    public async Task EvaluateAsync_HighCount_TriggeredWithFullContribution()
    {
        SetupCount(100);

        var result = await _sut.EvaluateAsync(BuildContext());

        result.Triggered.Should().BeTrue();
        result.RiskContribution.Should().Be(1.0);
        result.Detail.Should().Contain("100");
    }

    [Fact]
    public async Task EvaluateAsync_UsesCorrectSsnHashAndWindowStart()
    {
        const string ssnHash = "test-ssn-hash";
        var submissionTime = new DateTime(2026, 4, 12, 12, 0, 0, DateTimeKind.Utc);
        var expectedWindowStart = submissionTime - Window;

        _repositoryMock
            .Setup(r => r.CountRecentBySSNHashAsync(ssnHash, expectedWindowStart, It.IsAny<CancellationToken>()))
            .ReturnsAsync(0);

        var context = new FraudRuleContext(
            SsnHash: ssnHash,
            PropertyAddress: "123 Main St",
            Income: 50_000m,
            LoanAmount: 200_000m,
            GeoLocation: new GeoLocation(0, 0, "US"),
            SubmissionTimestamp: submissionTime);

        await _sut.EvaluateAsync(context);

        _repositoryMock.Verify(
            r => r.CountRecentBySSNHashAsync(ssnHash, expectedWindowStart, It.IsAny<CancellationToken>()),
            Times.Once);
    }

    // ── Helpers ──────────────────────────────────────────────────────

    private void SetupCount(int count)
    {
        _repositoryMock
            .Setup(r => r.CountRecentBySSNHashAsync(It.IsAny<string>(), It.IsAny<DateTime>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(count);
    }

    private static FraudRuleContext BuildContext() =>
        new("hash", "address", 50_000m, 200_000m,
            new GeoLocation(0, 0, "US"),
            new DateTime(2026, 4, 12, 10, 0, 0, DateTimeKind.Utc));
}
