using MortgageFraud.Application.Abstractions;
using StackExchange.Redis;
using Microsoft.Extensions.Logging;

namespace MortgageFraud.Infrastructure.Cache;

/// <summary>
/// Redis-backed cache for ML fraud scores written by the Databricks batch scoring job.
/// Cache key: fraud:mlscore:{ssnHash}   Default TTL: 15 minutes.
/// On any Redis error: logs a warning and returns null (fail-open strategy).
/// </summary>
public sealed class RedisFraudScoreCache : IFraudScoreCache
{
    private static readonly TimeSpan DefaultTtl = TimeSpan.FromMinutes(15);

    private readonly IConnectionMultiplexer _redis;
    private readonly ILogger<RedisFraudScoreCache> _logger;

    public RedisFraudScoreCache(IConnectionMultiplexer redis, ILogger<RedisFraudScoreCache> logger)
    {
        _redis = redis;
        _logger = logger;
    }

    public async Task<double?> GetMlScoreAsync(string ssnHash, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ssnHash);

        try
        {
            var db = _redis.GetDatabase();
            var cacheKey = BuildKey(ssnHash);
            var value = await db.StringGetAsync(cacheKey);

            if (value.IsNullOrEmpty)
            {
                _logger.LogDebug("Redis cache MISS for key {CacheKey}.", cacheKey);
                return null;
            }

            if (double.TryParse(value.ToString(), System.Globalization.NumberStyles.Float,
                System.Globalization.CultureInfo.InvariantCulture, out var score))
            {
                _logger.LogDebug("Redis cache HIT for key {CacheKey}. Score={Score:F4}", cacheKey, score);
                return score;
            }

            _logger.LogWarning("Redis cache entry for key {CacheKey} is not a valid double: '{Value}'.", cacheKey, value);
            return null;
        }
        catch (Exception ex) when (ex is RedisException or RedisTimeoutException or RedisConnectionException)
        {
            _logger.LogWarning(ex, "Redis cache read failed for SSN hash prefix {Prefix}. Returning null.",
                ssnHash[..Math.Min(ssnHash.Length, 8)]);
            return null;
        }
    }

    public async Task SetMlScoreAsync(
        string ssnHash,
        double score,
        TimeSpan? ttl = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ssnHash);

        try
        {
            var db = _redis.GetDatabase();
            var cacheKey = BuildKey(ssnHash);
            var scoreStr = score.ToString("F6", System.Globalization.CultureInfo.InvariantCulture);

            await db.StringSetAsync(cacheKey, scoreStr, ttl ?? DefaultTtl);
            _logger.LogDebug("Redis cache SET key {CacheKey} Score={Score:F4} TTL={Ttl}.", cacheKey, score, ttl ?? DefaultTtl);
        }
        catch (Exception ex) when (ex is RedisException or RedisTimeoutException or RedisConnectionException)
        {
            _logger.LogWarning(ex, "Redis cache write failed for SSN hash prefix {Prefix}.",
                ssnHash[..Math.Min(ssnHash.Length, 8)]);
        }
    }

    private static string BuildKey(string ssnHash) => $"fraud:mlscore:{ssnHash}";
}
