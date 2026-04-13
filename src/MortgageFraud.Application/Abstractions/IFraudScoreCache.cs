namespace MortgageFraud.Application.Abstractions;

public interface IFraudScoreCache
{
    /// <summary>
    /// Returns the cached ML fraud score for the given SSN hash, or null on cache miss.
    /// Cache key: fraud:mlscore:{ssnHash}  TTL: 15 minutes (set by Databricks batch job).
    /// </summary>
    Task<double?> GetMlScoreAsync(string ssnHash, CancellationToken cancellationToken = default);

    /// <summary>Allows Databricks (via its own Redis writer) to prime the cache; also used in tests.</summary>
    Task SetMlScoreAsync(string ssnHash, double score, TimeSpan? ttl = null, CancellationToken cancellationToken = default);
}
