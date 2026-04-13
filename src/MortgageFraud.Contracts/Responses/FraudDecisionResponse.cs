namespace MortgageFraud.Contracts.Responses;

public sealed class FraudDecisionResponse
{
    public Guid ApplicationId { get; init; }
    public string RiskBand { get; init; } = default!;
    public double FinalScore { get; init; }
    public string Explanation { get; init; } = default!;
    public bool RequiresManualReview { get; init; }
    public bool IsMlScorePending { get; init; }
    public string[] TriggeredRules { get; init; } = Array.Empty<string>();
}
