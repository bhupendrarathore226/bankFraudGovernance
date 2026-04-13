using Microsoft.EntityFrameworkCore;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Domain.Entities;

namespace MortgageFraud.Infrastructure.Persistence.Repositories;

public sealed class MortgageApplicationRepository : IMortgageApplicationRepository
{
    private readonly ApplicationDbContext _context;

    public MortgageApplicationRepository(ApplicationDbContext context)
    {
        _context = context;
    }

    public async Task AddAsync(MortgageApplication application, CancellationToken cancellationToken = default)
    {
        await _context.MortgageApplications.AddAsync(application, cancellationToken);
    }

    public Task<MortgageApplication?> GetByIdAsync(Guid id, CancellationToken cancellationToken = default)
    {
        return _context.MortgageApplications
            .AsNoTracking()
            .FirstOrDefaultAsync(a => a.Id == id, cancellationToken);
    }

    public Task<int> CountRecentBySSNHashAsync(
        string ssnHash,
        DateTime since,
        CancellationToken cancellationToken = default)
    {
        return _context.MortgageApplications
            .AsNoTracking()
            .CountAsync(a => a.SsnHash == ssnHash && a.SubmissionTimestamp >= since, cancellationToken);
    }

    public Task<bool> ExistsBySSNHashAndPropertyAddressAsync(
        string ssnHash,
        string propertyAddress,
        CancellationToken cancellationToken = default)
    {
        return _context.MortgageApplications
            .AsNoTracking()
            .AnyAsync(a => a.SsnHash == ssnHash && a.PropertyAddress == propertyAddress, cancellationToken);
    }

    public async Task<IReadOnlyList<string>> GetRecentCountryCodesBySSNHashAsync(
        string ssnHash,
        DateTime since,
        CancellationToken cancellationToken = default)
    {
        return await _context.MortgageApplications
            .AsNoTracking()
            .Where(a => a.SsnHash == ssnHash && a.SubmissionTimestamp >= since)
            .Select(a => a.GeoLocation.CountryCode)
            .Distinct()
            .ToListAsync(cancellationToken);
    }
}
