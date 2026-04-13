using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using MortgageFraud.Domain.Entities;

namespace MortgageFraud.Infrastructure.Persistence.Configurations;

public sealed class MortgageApplicationConfiguration : IEntityTypeConfiguration<MortgageApplication>
{
    public void Configure(EntityTypeBuilder<MortgageApplication> builder)
    {
        builder.ToTable("MortgageApplications");
        builder.HasKey(x => x.Id);

        builder.Property(x => x.Id).ValueGeneratedNever();
        builder.Property(x => x.ApplicantId).HasMaxLength(100).IsRequired();
        builder.Property(x => x.SsnHash).HasMaxLength(64).IsRequired();
        builder.Property(x => x.FullName).HasMaxLength(200).IsRequired();
        builder.Property(x => x.Income).HasColumnType("decimal(18,2)").IsRequired();
        builder.Property(x => x.PropertyAddress).HasMaxLength(500).IsRequired();
        builder.Property(x => x.LoanAmount).HasColumnType("decimal(18,2)").IsRequired();
        builder.Property(x => x.SubmissionTimestamp).IsRequired();
        builder.Property(x => x.Status).HasConversion<string>().HasMaxLength(30).IsRequired();
        builder.Property(x => x.CreatedAt).IsRequired();
        builder.Property(x => x.UpdatedAt);

        // GeoLocation as owned entity
        builder.OwnsOne(x => x.GeoLocation, geo =>
        {
            geo.Property(g => g.Latitude).HasColumnName("GeoLatitude").HasColumnType("float").IsRequired();
            geo.Property(g => g.Longitude).HasColumnName("GeoLongitude").HasColumnType("float").IsRequired();
            geo.Property(g => g.CountryCode).HasColumnName("GeoCountryCode").HasMaxLength(2).IsRequired();
        });

        // Indexes for fraud rule queries
        builder.HasIndex(x => x.SsnHash).HasDatabaseName("IX_MortgageApplications_SsnHash");
        builder.HasIndex(x => new { x.SsnHash, x.SubmissionTimestamp })
            .HasDatabaseName("IX_MortgageApplications_SsnHash_SubmissionTimestamp");

        // Ignore domain events — they are not persisted
        builder.Ignore(x => x.DomainEvents);
    }
}
