using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Application.FraudRules;

public interface IFraudRule
{
    string RuleName { get; }
    Task<RuleResult> EvaluateAsync(FraudRuleContext context, CancellationToken cancellationToken = default);
}
