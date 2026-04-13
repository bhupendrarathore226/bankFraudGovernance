using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Domain.Entities;

/// <summary>
/// Persisted record of the combined fraud decision for an application.
/// 1:1 with MortgageApplication.
/// </summary>
public sealed class FraudDecisionRecord
{
    public Guid Id { get; private set; }
    public Guid ApplicationId { get; private set; }
    public RiskBand RiskBand { get; private set; }
    public double FinalScore { get; private set; }
    public string Explanation { get; private set; } = default!;
    public bool RequiresManualReview { get; private set; }
    public bool IsMlScorePending { get; private set; }
    public DateTime CreatedAt { get; private set; }

    // Required by EF Core
    private FraudDecisionRecord() { }

    public static FraudDecisionRecord Create(Guid applicationId, FraudDecision decision)
    {
        ArgumentNullException.ThrowIfNull(decision);

        return new FraudDecisionRecord
        {
            Id = Guid.NewGuid(),
            ApplicationId = applicationId,
            RiskBand = decision.RiskBand,
            FinalScore = decision.FinalScore,
            Explanation = decision.Explanation,
            RequiresManualReview = decision.RequiresManualReview,
            IsMlScorePending = decision.IsMlScorePending,
            CreatedAt = DateTime.UtcNow
        };
    }
}
