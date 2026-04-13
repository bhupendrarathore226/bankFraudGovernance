using MediatR;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Contracts.Responses;

namespace MortgageFraud.Application.Queries;

public sealed class GetAuditTrailQueryHandler : IRequestHandler<GetAuditTrailQuery, AuditTrailResponse?>
{
    private readonly IAuditTrailRepository _repository;
    private readonly IMortgageApplicationRepository _applicationRepository;

    public GetAuditTrailQueryHandler(
        IAuditTrailRepository repository,
        IMortgageApplicationRepository applicationRepository)
    {
        _repository = repository;
        _applicationRepository = applicationRepository;
    }

    public async Task<AuditTrailResponse?> Handle(GetAuditTrailQuery request, CancellationToken cancellationToken)
    {
        // Verify the application exists before returning its audit trail
        var application = await _applicationRepository.GetByIdAsync(request.ApplicationId, cancellationToken);

        if (application is null)
            return null;

        var entries = await _repository.GetByApplicationIdAsync(request.ApplicationId, cancellationToken);

        return new AuditTrailResponse
        {
            ApplicationId = request.ApplicationId,
            Entries = entries
                .OrderBy(e => e.OccurredAt)
                .Select(e => new AuditEntryDto
                {
                    Id = e.Id,
                    EventType = e.EventType,
                    EventData = e.EventData,
                    Actor = e.Actor,
                    OccurredAt = e.OccurredAt
                })
                .ToList()
        };
    }
}
