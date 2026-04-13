namespace MortgageFraud.Application.Abstractions;

public interface ISsnHashingService
{
    /// <summary>
    /// Computes a deterministic HMAC-SHA256 hex digest of the raw SSN using a Key Vault-stored secret.
    /// This is used consistently so the same SSN always produces the same hash for deduplication.
    /// </summary>
    Task<string> HashAsync(string rawSsn, CancellationToken cancellationToken = default);
}
