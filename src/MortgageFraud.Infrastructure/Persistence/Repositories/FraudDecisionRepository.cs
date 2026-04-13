using Microsoft.EntityFrameworkCore;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Domain.Entities;

namespace MortgageFraud.Infrastructure.Persistence.Repositories;

public sealed class AuditTrailRepository : IAuditTrailRepository
{
    private readonly ApplicationDbContext _context;

    public AuditTrailRepository(ApplicationDbContext context)
    {
        _context = context;
    }

    public async Task AddAsync(AuditTrailEntry entry, CancellationToken cancellationToken = default)
    {
        await _context.AuditTrailEntries.AddAsync(entry, cancellationToken);
    }

    public async Task<IReadOnlyList<AuditTrailEntry>> GetByApplicationIdAsync(
        Guid applicationId,
        CancellationToken cancellationToken = default)
    {
        return await _context.AuditTrailEntries
            .AsNoTracking()
            .Where(e => e.ApplicationId == applicationId)
            .OrderBy(e => e.OccurredAt)
            .ToListAsync(cancellationToken);
    }
}

public sealed class FraudDecisionRepository : IFraudDecisionRepository
{
    private readonly ApplicationDbContext _context;

    public FraudDecisionRepository(ApplicationDbContext context)
    {
        _context = context;
    }

    public async Task AddAsync(FraudDecisionRecord record, CancellationToken cancellationToken = default)
    {
        await _context.FraudDecisionRecords.AddAsync(record, cancellationToken);
    }

    public Task<FraudDecisionRecord?> GetByApplicationIdAsync(
        Guid applicationId,
        CancellationToken cancellationToken = default)
    {
        return _context.FraudDecisionRecords
            .AsNoTracking()
            .FirstOrDefaultAsync(r => r.ApplicationId == applicationId, cancellationToken);
    }
}
