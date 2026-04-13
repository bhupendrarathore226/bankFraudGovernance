using MediatR;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Contracts.Responses;

namespace MortgageFraud.Application.Queries;

public sealed class GetFraudScoreQueryHandler : IRequestHandler<GetFraudScoreQuery, FraudScoreResponse?>
{
    private readonly IFraudDecisionRepository _repository;

    public GetFraudScoreQueryHandler(IFraudDecisionRepository repository)
    {
        _repository = repository;
    }

    public async Task<FraudScoreResponse?> Handle(GetFraudScoreQuery request, CancellationToken cancellationToken)
    {
        var record = await _repository.GetByApplicationIdAsync(request.ApplicationId, cancellationToken);

        if (record is null)
            return null;

        return new FraudScoreResponse
        {
            ApplicationId = record.ApplicationId,
            RiskBand = record.RiskBand.ToString(),
            FinalScore = record.FinalScore,
            RequiresManualReview = record.RequiresManualReview,
            IsMlScorePending = record.IsMlScorePending,
            Explanation = record.Explanation,
            DecisionTimestamp = record.CreatedAt
        };
    }
}
