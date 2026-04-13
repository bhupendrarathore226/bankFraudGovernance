using MortgageFraud.Domain.Entities;

namespace MortgageFraud.Application.Abstractions;

public interface IFraudDecisionRepository
{
    Task AddAsync(FraudDecisionRecord record, CancellationToken cancellationToken = default);
    Task<FraudDecisionRecord?> GetByApplicationIdAsync(Guid applicationId, CancellationToken cancellationToken = default);
}
