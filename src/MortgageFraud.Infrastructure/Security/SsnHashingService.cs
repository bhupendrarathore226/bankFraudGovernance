using Azure.Identity;
using Azure.Security.KeyVault.Secrets;
using MortgageFraud.Application.Abstractions;
using System.Security.Cryptography;
using System.Text;

namespace MortgageFraud.Infrastructure.Security;

/// <summary>
/// Computes a deterministic HMAC-SHA256 hex digest of the raw SSN.
/// The HMAC key is fetched from Azure Key Vault using Managed Identity and cached in memory.
/// Key refresh occurs at startup only — the key must remain stable for deduplication to work.
/// </summary>
public sealed class SsnHashingService : ISsnHashingService, IDisposable
{
    private readonly SecretClient _secretClient;
    private readonly string _secretName;

    // Cached key material — single writer via SemaphoreSlim
    private byte[]? _keyBytes;
    private readonly SemaphoreSlim _lock = new(1, 1);

    public SsnHashingService(SecretClient secretClient, string secretName)
    {
        _secretClient = secretClient;
        _secretName = secretName;
    }

    public async Task<string> HashAsync(string rawSsn, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(rawSsn);

        var key = await GetOrLoadKeyAsync(cancellationToken);

        using var hmac = new HMACSHA256(key);
        var hashBytes = hmac.ComputeHash(Encoding.UTF8.GetBytes(rawSsn));
        return Convert.ToHexString(hashBytes).ToLowerInvariant();
    }

    private async Task<byte[]> GetOrLoadKeyAsync(CancellationToken cancellationToken)
    {
        if (_keyBytes is not null)
            return _keyBytes;

        await _lock.WaitAsync(cancellationToken);
        try
        {
            if (_keyBytes is not null)
                return _keyBytes;

            var response = await _secretClient.GetSecretAsync(_secretName, cancellationToken: cancellationToken);
            var secretValue = response.Value.Value
                ?? throw new InvalidOperationException($"Key Vault secret '{_secretName}' is null or empty.");

            _keyBytes = Convert.FromBase64String(secretValue);
            return _keyBytes;
        }
        finally
        {
            _lock.Release();
        }
    }

    public void Dispose()
    {
        _lock.Dispose();
        // Zero out key material from memory
        if (_keyBytes is not null)
        {
            CryptographicOperations.ZeroMemory(_keyBytes);
            _keyBytes = null;
        }
    }
}
