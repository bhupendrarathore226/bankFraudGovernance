using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using MortgageFraud.Domain.Entities;

namespace MortgageFraud.Infrastructure.Persistence.Configurations;

public sealed class AuditTrailEntryConfiguration : IEntityTypeConfiguration<AuditTrailEntry>
{
    public void Configure(EntityTypeBuilder<AuditTrailEntry> builder)
    {
        builder.ToTable("AuditTrailEntries");
        builder.HasKey(x => x.Id);

        builder.Property(x => x.Id).ValueGeneratedNever();
        builder.Property(x => x.ApplicationId).IsRequired();
        builder.Property(x => x.EventType).HasMaxLength(200).IsRequired();
        builder.Property(x => x.EventData).HasColumnType("nvarchar(max)").IsRequired();
        builder.Property(x => x.Actor).HasMaxLength(200).IsRequired();
        builder.Property(x => x.OccurredAt).IsRequired();

        builder.HasIndex(x => x.ApplicationId)
            .HasDatabaseName("IX_AuditTrailEntries_ApplicationId");
    }
}

public sealed class FraudDecisionRecordConfiguration : IEntityTypeConfiguration<FraudDecisionRecord>
{
    public void Configure(EntityTypeBuilder<FraudDecisionRecord> builder)
    {
        builder.ToTable("FraudDecisionRecords");
        builder.HasKey(x => x.Id);

        builder.Property(x => x.Id).ValueGeneratedNever();
        builder.Property(x => x.ApplicationId).IsRequired();
        builder.Property(x => x.RiskBand).HasConversion<string>().HasMaxLength(20).IsRequired();
        builder.Property(x => x.FinalScore).HasColumnType("float").IsRequired();
        builder.Property(x => x.Explanation).HasColumnType("nvarchar(max)").IsRequired();
        builder.Property(x => x.RequiresManualReview).IsRequired();
        builder.Property(x => x.IsMlScorePending).IsRequired();
        builder.Property(x => x.CreatedAt).IsRequired();

        builder.HasIndex(x => x.ApplicationId)
            .IsUnique()
            .HasDatabaseName("IX_FraudDecisionRecords_ApplicationId_Unique");
    }
}
