using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Application.FraudRules;

public interface IRealTimeFraudRulesEngine
{
    Task<RulesEngineResult> EvaluateAsync(FraudRuleContext context, CancellationToken cancellationToken = default);
}
