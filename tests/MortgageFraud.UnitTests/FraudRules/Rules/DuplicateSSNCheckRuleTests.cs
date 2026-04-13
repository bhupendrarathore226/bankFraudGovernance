using FluentAssertions;
using Moq;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Application.FraudRules;
using MortgageFraud.Application.FraudRules.Rules;
using MortgageFraud.Domain.ValueObjects;
using Xunit;

namespace MortgageFraud.UnitTests.FraudRules.Rules;

public sealed class DuplicateSSNCheckRuleTests
{
    private readonly Mock<IMortgageApplicationRepository> _repositoryMock = new();
    private readonly DuplicateSSNCheckRule _sut;

    public DuplicateSSNCheckRuleTests()
    {
        _sut = new DuplicateSSNCheckRule(_repositoryMock.Object);
    }

    [Fact]
    public void RuleName_IsDuplicateSSNCheck()
    {
        _sut.RuleName.Should().Be("DuplicateSSNCheck");
    }

    [Fact]
    public async Task EvaluateAsync_NoDuplicate_NotTriggered()
    {
        _repositoryMock
            .Setup(r => r.ExistsBySSNHashAndPropertyAddressAsync(
                It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(false);

        var result = await _sut.EvaluateAsync(BuildContext());

        result.Triggered.Should().BeFalse();
        result.RiskContribution.Should().Be(0.0);
    }

    [Fact]
    public async Task EvaluateAsync_DuplicateFound_TriggeredWithFullContribution()
    {
        _repositoryMock
            .Setup(r => r.ExistsBySSNHashAndPropertyAddressAsync(
                It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        var result = await _sut.EvaluateAsync(BuildContext());

        result.Triggered.Should().BeTrue();
        result.RiskContribution.Should().Be(1.0);
        result.Detail.Should().NotBeNullOrEmpty();
    }

    [Fact]
    public async Task EvaluateAsync_ForwardsSsnHashAndPropertyAddressToRepository()
    {
        const string ssnHash = "specific-hash";
        const string address = "456 Oak Avenue";

        _repositoryMock
            .Setup(r => r.ExistsBySSNHashAndPropertyAddressAsync(
                ssnHash, address, It.IsAny<CancellationToken>()))
            .ReturnsAsync(false);

        var context = new FraudRuleContext(
            SsnHash: ssnHash,
            PropertyAddress: address,
            Income: 60_000m,
            LoanAmount: 300_000m,
            GeoLocation: new GeoLocation(0, 0, "GB"),
            SubmissionTimestamp: DateTime.UtcNow);

        await _sut.EvaluateAsync(context);

        _repositoryMock.Verify(
            r => r.ExistsBySSNHashAndPropertyAddressAsync(ssnHash, address, It.IsAny<CancellationToken>()),
            Times.Once);
    }

    private static FraudRuleContext BuildContext() =>
        new("hash", "123 Main St", 50_000m, 200_000m,
            new GeoLocation(0, 0, "US"),
            DateTime.UtcNow);
}
