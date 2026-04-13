using MortgageFraud.Application.Abstractions;

namespace MortgageFraud.IntegrationTests.Infrastructure.Stubs;

/// <summary>
/// Always returns a cache miss and silently ignores writes.
/// Ensures integration tests run without a real Redis instance.
/// Mirrors the production fail-open contract.
/// </summary>
internal sealed class NullFraudScoreCache : IFraudScoreCache
{
    public Task<double?> GetMlScoreAsync(string ssnHash, CancellationToken cancellationToken = default)
        => Task.FromResult<double?>(null);

    public Task SetMlScoreAsync(string ssnHash, double score, TimeSpan? ttl = null, CancellationToken cancellationToken = default)
        => Task.CompletedTask;
}
