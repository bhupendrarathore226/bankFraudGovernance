using MortgageFraud.Application.Abstractions;
using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Application.FraudRules.Rules;

/// <summary>
/// Rule: Applications originating from 2 different countries under the same SSN hash within 2 hours → HIGH risk.
/// Detects impossible travel / geo-spoofing patterns.
/// </summary>
public sealed class GeoAnomalyCheckRule : IFraudRule
{
    private static readonly TimeSpan WindowDuration = TimeSpan.FromHours(2);

    private readonly IMortgageApplicationRepository _repository;

    public GeoAnomalyCheckRule(IMortgageApplicationRepository repository)
    {
        _repository = repository;
    }

    public string RuleName => "GeoAnomalyCheck";

    public async Task<RuleResult> EvaluateAsync(FraudRuleContext context, CancellationToken cancellationToken = default)
    {
        var windowStart = context.SubmissionTimestamp - WindowDuration;

        var recentCountryCodes = await _repository.GetRecentCountryCodesBySSNHashAsync(
            context.SsnHash, windowStart, cancellationToken);

        // Include the current submission's country code
        var allCountryCodes = new HashSet<string>(recentCountryCodes, StringComparer.OrdinalIgnoreCase)
        {
            context.GeoLocation.CountryCode
        };

        if (allCountryCodes.Count >= 2)
        {
            return new RuleResult(
                RuleName,
                Triggered: true,
                RiskContribution: 1.0,
                Detail: $"Applications detected from {allCountryCodes.Count} different countries within a {(int)WindowDuration.TotalHours}-hour window: [{string.Join(", ", allCountryCodes)}].");
        }

        return new RuleResult(RuleName, Triggered: false, RiskContribution: 0.0);
    }
}
