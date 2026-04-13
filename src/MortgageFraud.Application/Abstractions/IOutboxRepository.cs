using MortgageFraud.Domain.Entities;

namespace MortgageFraud.Application.Abstractions;

public interface IOutboxRepository
{
    Task AddAsync(OutboxMessage message, CancellationToken cancellationToken = default);

    /// <summary>Returns at most <paramref name="batchSize"/> unprocessed messages ordered by CreatedAt ascending.</summary>
    Task<IReadOnlyList<OutboxMessage>> GetUnprocessedAsync(int batchSize, CancellationToken cancellationToken = default);

    Task SaveChangesAsync(CancellationToken cancellationToken = default);
}
