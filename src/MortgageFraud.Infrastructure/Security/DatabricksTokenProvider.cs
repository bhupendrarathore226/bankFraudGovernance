using Azure.Core;
using Azure.Identity;
using Microsoft.Extensions.Logging;

namespace MortgageFraud.Infrastructure.Security;

/// <summary>
/// Provides short-lived AAD access tokens for authenticating to Databricks SQL.
/// Tokens are cached and proactively refreshed 5 minutes before expiry.
/// Thread-safe via SemaphoreSlim.
/// Databricks AAD resource ID: 2ff814a6-3304-4ab8-85cb-cd0e6f879c1d
/// </summary>
public sealed class DatabricksTokenProvider : IDisposable
{
    private static readonly string[] DatabricksScopes = ["2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default"];
    private static readonly TimeSpan RefreshBuffer = TimeSpan.FromMinutes(5);

    private readonly TokenCredential _credential;
    private readonly ILogger<DatabricksTokenProvider> _logger;
    private readonly SemaphoreSlim _lock = new(1, 1);

    private AccessToken? _cachedToken;

    public DatabricksTokenProvider(TokenCredential credential, ILogger<DatabricksTokenProvider> logger)
    {
        _credential = credential;
        _logger = logger;
    }

    /// <summary>Returns a valid Bearer token string, refreshing if within the 5-minute buffer.</summary>
    public async Task<string> GetTokenAsync(CancellationToken cancellationToken = default)
    {
        if (_cachedToken.HasValue && _cachedToken.Value.ExpiresOn > DateTimeOffset.UtcNow + RefreshBuffer)
            return _cachedToken.Value.Token;

        await _lock.WaitAsync(cancellationToken);
        try
        {
            // Double-check after acquiring lock
            if (_cachedToken.HasValue && _cachedToken.Value.ExpiresOn > DateTimeOffset.UtcNow + RefreshBuffer)
                return _cachedToken.Value.Token;

            _logger.LogInformation("Acquiring new Databricks AAD token.");
            var tokenRequest = new TokenRequestContext(DatabricksScopes);
            _cachedToken = await _credential.GetTokenAsync(tokenRequest, cancellationToken);

            _logger.LogInformation("Databricks AAD token acquired. Expires at {ExpiresOn:O}.", _cachedToken.Value.ExpiresOn);
            return _cachedToken.Value.Token;
        }
        finally
        {
            _lock.Release();
        }
    }

    public void Dispose() => _lock.Dispose();
}
