using MortgageFraud.Application.Abstractions;
using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Application.FraudRules.Rules;

/// <summary>
/// Rule: An application with the identical SSN hash AND identical property address already exists → HIGH risk.
/// Detects re-submissions for the same property using the same identity.
/// </summary>
public sealed class DuplicateSSNCheckRule : IFraudRule
{
    private readonly IMortgageApplicationRepository _repository;

    public DuplicateSSNCheckRule(IMortgageApplicationRepository repository)
    {
        _repository = repository;
    }

    public string RuleName => "DuplicateSSNCheck";

    public async Task<RuleResult> EvaluateAsync(FraudRuleContext context, CancellationToken cancellationToken = default)
    {
        var exists = await _repository.ExistsBySSNHashAndPropertyAddressAsync(
            context.SsnHash, context.PropertyAddress, cancellationToken);

        if (exists)
        {
            return new RuleResult(
                RuleName,
                Triggered: true,
                RiskContribution: 1.0,
                Detail: "Duplicate application detected: same SSN hash and property address already on record.");
        }

        return new RuleResult(RuleName, Triggered: false, RiskContribution: 0.0);
    }
}
