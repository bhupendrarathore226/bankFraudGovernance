using MediatR;
using MortgageFraud.Contracts.Responses;

namespace MortgageFraud.Application.Queries;

public sealed record GetHighRiskPatternsQuery(int Limit = 50) : IRequest<HighRiskPatternResponse>;
