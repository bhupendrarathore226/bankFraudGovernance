using System.Security.Cryptography;
using System.Text;
using MortgageFraud.Application.Abstractions;

namespace MortgageFraud.IntegrationTests.Infrastructure.Stubs;

/// <summary>
/// Deterministic SSN hashing service for integration tests.
/// Uses a fixed HMAC key so the same SSN always produces the same hash,
/// enabling predictable assertion on persisted fields.
/// The key is test-only and NEVER used in production.
/// </summary>
internal sealed class DeterministicSsnHashingService : ISsnHashingService
{
    private static readonly byte[] TestKey =
        Encoding.UTF8.GetBytes("integration-test-hmac-key-32-bytes!!");

    public Task<string> HashAsync(string rawSsn, CancellationToken cancellationToken = default)
    {
        using var hmac = new HMACSHA256(TestKey);
        var hashBytes = hmac.ComputeHash(Encoding.UTF8.GetBytes(rawSsn));
        return Task.FromResult(Convert.ToHexString(hashBytes).ToLowerInvariant());
    }
}
