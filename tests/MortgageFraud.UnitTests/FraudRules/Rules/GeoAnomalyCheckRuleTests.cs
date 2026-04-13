using FluentAssertions;
using Moq;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Application.FraudRules;
using MortgageFraud.Application.FraudRules.Rules;
using MortgageFraud.Domain.ValueObjects;
using Xunit;

namespace MortgageFraud.UnitTests.FraudRules.Rules;

public sealed class GeoAnomalyCheckRuleTests
{
    private readonly Mock<IMortgageApplicationRepository> _repositoryMock = new();
    private readonly GeoAnomalyCheckRule _sut;

    // Rule fires when >= 2 distinct country codes within 2-hour window
    private static readonly TimeSpan Window = TimeSpan.FromHours(2);

    public GeoAnomalyCheckRuleTests()
    {
        _sut = new GeoAnomalyCheckRule(_repositoryMock.Object);
    }

    [Fact]
    public void RuleName_IsGeoAnomalyCheck()
    {
        _sut.RuleName.Should().Be("GeoAnomalyCheck");
    }

    [Fact]
    public async Task EvaluateAsync_NoRecentApplications_NotTriggered()
    {
        SetupRecentCountryCodes(Array.Empty<string>());

        // Current submission is "US" — only 1 distinct country → not triggered
        var result = await _sut.EvaluateAsync(BuildContext("US"));

        result.Triggered.Should().BeFalse();
        result.RiskContribution.Should().Be(0.0);
    }

    [Fact]
    public async Task EvaluateAsync_RecentApplicationsSameCountry_NotTriggered()
    {
        SetupRecentCountryCodes(new[] { "US", "US" });

        var result = await _sut.EvaluateAsync(BuildContext("US"));

        result.Triggered.Should().BeFalse();
    }

    [Fact]
    public async Task EvaluateAsync_DifferentCountryCodeInWindow_Triggered()
    {
        // Recent applications from "US"; current submission from "GB" → 2 distinct → triggered
        SetupRecentCountryCodes(new[] { "US" });

        var result = await _sut.EvaluateAsync(BuildContext("GB"));

        result.Triggered.Should().BeTrue();
        result.RiskContribution.Should().Be(1.0);
    }

    [Fact]
    public async Task EvaluateAsync_ThreeCountryCodes_TriggeredAndDetailMentionsCount()
    {
        SetupRecentCountryCodes(new[] { "US", "DE" });

        var result = await _sut.EvaluateAsync(BuildContext("JP"));

        result.Triggered.Should().BeTrue();
        result.Detail.Should().Contain("3");
    }

    [Fact]
    public async Task EvaluateAsync_CountryCodeMatchIsCaseInsensitive()
    {
        // Recent "us" (lowercase) and current "US" (uppercase) — same country
        SetupRecentCountryCodes(new[] { "us" });

        var result = await _sut.EvaluateAsync(BuildContext("US"));

        result.Triggered.Should().BeFalse();
    }

    [Fact]
    public async Task EvaluateAsync_ForwardsCorrectWindowStartToRepository()
    {
        var submissionTime = new DateTime(2026, 4, 12, 14, 0, 0, DateTimeKind.Utc);
        var expectedWindowStart = submissionTime - Window;
        const string ssnHash = "geo-test-hash";

        _repositoryMock
            .Setup(r => r.GetRecentCountryCodesBySSNHashAsync(
                ssnHash, expectedWindowStart, It.IsAny<CancellationToken>()))
            .ReturnsAsync(Array.Empty<string>());

        var context = new FraudRuleContext(
            SsnHash: ssnHash,
            PropertyAddress: "Test",
            Income: 50_000m,
            LoanAmount: 200_000m,
            GeoLocation: new GeoLocation(0, 0, "US"),
            SubmissionTimestamp: submissionTime);

        await _sut.EvaluateAsync(context);

        _repositoryMock.Verify(
            r => r.GetRecentCountryCodesBySSNHashAsync(ssnHash, expectedWindowStart, It.IsAny<CancellationToken>()),
            Times.Once);
    }

    // ── Helpers ──────────────────────────────────────────────────────

    private void SetupRecentCountryCodes(IReadOnlyList<string> codes)
    {
        _repositoryMock
            .Setup(r => r.GetRecentCountryCodesBySSNHashAsync(
                It.IsAny<string>(), It.IsAny<DateTime>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(codes);
    }

    private static FraudRuleContext BuildContext(string countryCode) =>
        new("hash", "123 Main St", 50_000m, 200_000m,
            new GeoLocation(0, 0, countryCode),
            new DateTime(2026, 4, 12, 14, 0, 0, DateTimeKind.Utc));
}
