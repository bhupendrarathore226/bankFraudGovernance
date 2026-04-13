using Microsoft.EntityFrameworkCore;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Domain.Entities;
using MortgageFraud.Infrastructure.Persistence.Configurations;

namespace MortgageFraud.Infrastructure.Persistence;

public sealed class ApplicationDbContext : DbContext, IUnitOfWork
{
    public DbSet<MortgageApplication> MortgageApplications => Set<MortgageApplication>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<AuditTrailEntry> AuditTrailEntries => Set<AuditTrailEntry>();
    public DbSet<FraudDecisionRecord> FraudDecisionRecords => Set<FraudDecisionRecord>();

    public ApplicationDbContext(DbContextOptions<ApplicationDbContext> options) : base(options) { }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ApplyConfiguration(new MortgageApplicationConfiguration());
        modelBuilder.ApplyConfiguration(new OutboxMessageConfiguration());
        modelBuilder.ApplyConfiguration(new AuditTrailEntryConfiguration());
        modelBuilder.ApplyConfiguration(new FraudDecisionRecordConfiguration());
    }

    // IUnitOfWork — EF Core uses a single implicit transaction per SaveChangesAsync call
    public override Task<int> SaveChangesAsync(CancellationToken cancellationToken = default)
        => base.SaveChangesAsync(cancellationToken);
}
