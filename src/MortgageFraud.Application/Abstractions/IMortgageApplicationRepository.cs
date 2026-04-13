using MortgageFraud.Domain.Entities;

namespace MortgageFraud.Application.Abstractions;

public interface IMortgageApplicationRepository
{
    Task AddAsync(MortgageApplication application, CancellationToken cancellationToken = default);
    Task<MortgageApplication?> GetByIdAsync(Guid id, CancellationToken cancellationToken = default);

    /// <summary>Count applications from the same SSN hash submitted after <paramref name="since"/>.</summary>
    Task<int> CountRecentBySSNHashAsync(string ssnHash, DateTime since, CancellationToken cancellationToken = default);

    /// <summary>Returns true if an application with the same SSN hash and exact property address already exists.</summary>
    Task<bool> ExistsBySSNHashAndPropertyAddressAsync(string ssnHash, string propertyAddress, CancellationToken cancellationToken = default);

    /// <summary>Returns the distinct country codes of applications submitted by the same SSN hash after <paramref name="since"/>.</summary>
    Task<IReadOnlyList<string>> GetRecentCountryCodesBySSNHashAsync(string ssnHash, DateTime since, CancellationToken cancellationToken = default);
}
