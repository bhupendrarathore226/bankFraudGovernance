using MortgageFraud.Domain.Entities;

namespace MortgageFraud.Application.Abstractions;

public interface IAuditTrailRepository
{
    Task AddAsync(AuditTrailEntry entry, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<AuditTrailEntry>> GetByApplicationIdAsync(Guid applicationId, CancellationToken cancellationToken = default);
}
