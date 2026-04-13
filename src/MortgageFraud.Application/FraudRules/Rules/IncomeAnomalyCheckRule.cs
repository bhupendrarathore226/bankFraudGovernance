using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Application.FraudRules.Rules;

/// <summary>
/// Rule: Declared income is less than 10% of the requested loan amount → MEDIUM risk.
/// This is a pure calculation rule that requires no repository access.
/// </summary>
public sealed class IncomeAnomalyCheckRule : IFraudRule
{
    private const double IncomeToLoanRatioThreshold = 0.10;

    public string RuleName => "IncomeAnomalyCheck";

    public Task<RuleResult> EvaluateAsync(FraudRuleContext context, CancellationToken cancellationToken = default)
    {
        if (context.LoanAmount <= 0)
        {
            return Task.FromResult(new RuleResult(RuleName, Triggered: false, RiskContribution: 0.0));
        }

        var ratio = (double)context.Income / (double)context.LoanAmount;

        if (ratio < IncomeToLoanRatioThreshold)
        {
            var riskContribution = 0.5; // MEDIUM contribution
            return Task.FromResult(new RuleResult(
                RuleName,
                Triggered: true,
                RiskContribution: riskContribution,
                Detail: $"Income-to-loan ratio of {ratio:P1} is below the threshold of {IncomeToLoanRatioThreshold:P0}."));
        }

        return Task.FromResult(new RuleResult(RuleName, Triggered: false, RiskContribution: 0.0));
    }
}
