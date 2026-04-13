using MediatR;
using MortgageFraud.Contracts.Responses;

namespace MortgageFraud.Application.Queries;

public sealed record GetVelocityReportQuery(int WindowMinutes = 60, int Limit = 100) : IRequest<VelocityReportResponse>;
