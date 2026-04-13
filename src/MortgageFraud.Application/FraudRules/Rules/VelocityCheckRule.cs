using MortgageFraud.Application.Abstractions;
using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Application.FraudRules.Rules;

/// <summary>
/// Rule: More than 3 applications from the same SSN hash within the last 10 minutes → HIGH risk.
/// </summary>
public sealed class VelocityCheckRule : IFraudRule
{
    private const int VelocityThreshold = 3;
    private static readonly TimeSpan WindowDuration = TimeSpan.FromMinutes(10);

    private readonly IMortgageApplicationRepository _repository;

    public VelocityCheckRule(IMortgageApplicationRepository repository)
    {
        _repository = repository;
    }

    public string RuleName => "VelocityCheck";

    public async Task<RuleResult> EvaluateAsync(FraudRuleContext context, CancellationToken cancellationToken = default)
    {
        var windowStart = context.SubmissionTimestamp - WindowDuration;

        var count = await _repository.CountRecentBySSNHashAsync(
            context.SsnHash, windowStart, cancellationToken);

        if (count > VelocityThreshold)
        {
            return new RuleResult(
                RuleName,
                Triggered: true,
                RiskContribution: 1.0,
                Detail: $"SSN hash submitted {count} times in the last {(int)WindowDuration.TotalMinutes} minutes (threshold: {VelocityThreshold}).");
        }

        return new RuleResult(RuleName, Triggered: false, RiskContribution: 0.0);
    }
}
