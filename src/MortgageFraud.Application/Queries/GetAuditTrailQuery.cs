using MediatR;
using MortgageFraud.Contracts.Responses;

namespace MortgageFraud.Application.Queries;

public sealed record GetAuditTrailQuery(Guid ApplicationId) : IRequest<AuditTrailResponse?>;
