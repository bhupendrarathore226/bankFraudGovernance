using MediatR;
using MortgageFraud.Contracts.Responses;

namespace MortgageFraud.Application.Queries;

public sealed record GetFraudScoreQuery(Guid ApplicationId) : IRequest<FraudScoreResponse?>;
