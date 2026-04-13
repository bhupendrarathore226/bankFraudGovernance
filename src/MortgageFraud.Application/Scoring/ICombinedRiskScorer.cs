using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Application.Scoring;

public interface ICombinedRiskScorer
{
    FraudDecision Score(RulesEngineResult rulesResult, double? mlScore);
}
