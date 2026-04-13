using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Serialization;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Infrastructure.Security;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace MortgageFraud.Infrastructure.Http;

public sealed class DatabricksOptions
{
    public string Host { get; set; } = default!;
    public string WarehouseId { get; set; } = default!;
    public int PollingIntervalMs { get; set; } = 500;
    public int MaxPollAttempts { get; set; } = 60;
}

/// <summary>
/// HTTP client for Databricks SQL REST API v2.
/// Implements async statement execution with result polling.
/// Uses AAD short-lived tokens (60-min rotation) via DatabricksTokenProvider.
/// Polly resilience is applied at the HttpClient level via DI configuration.
/// </summary>
public sealed class DatabricksSqlClient : IDatabricksSqlClient
{
    private readonly HttpClient _httpClient;
    private readonly DatabricksTokenProvider _tokenProvider;
    private readonly DatabricksOptions _options;
    private readonly ILogger<DatabricksSqlClient> _logger;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    public DatabricksSqlClient(
        HttpClient httpClient,
        DatabricksTokenProvider tokenProvider,
        IOptions<DatabricksOptions> options,
        ILogger<DatabricksSqlClient> logger)
    {
        _httpClient = httpClient;
        _tokenProvider = tokenProvider;
        _options = options.Value;
        _logger = logger;
    }

    public async Task<IReadOnlyList<IReadOnlyDictionary<string, object?>>> ExecuteQueryAsync(
        string sql,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sql);

        var token = await _tokenProvider.GetTokenAsync(cancellationToken);
        _httpClient.DefaultRequestHeaders.Authorization =
            new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", token);

        // Build statement request
        var namedParameters = parameters?
            .Select(kv => new DatabricksParameter
            {
                Name = kv.Key,
                Value = new DatabricksParameterValue { Value = kv.Value?.ToString() ?? string.Empty }
            })
            .ToArray();

        var requestBody = new DatabricksStatementRequest
        {
            WarehouseId = _options.WarehouseId,
            Statement = sql,
            WaitTimeout = "30s",
            OnWaitTimeout = "CONTINUE",
            Parameters = namedParameters
        };

        var response = await _httpClient.PostAsJsonAsync(
            $"https://{_options.Host}/api/2.0/sql/statements",
            requestBody,
            JsonOptions,
            cancellationToken);

        response.EnsureSuccessStatusCode();

        var result = await response.Content.ReadFromJsonAsync<DatabricksStatementResponse>(
            JsonOptions, cancellationToken)
            ?? throw new InvalidOperationException("Null response from Databricks SQL API.");

        // Poll until terminal state
        result = await PollUntilCompleteAsync(result, token, cancellationToken);

        if (result.Status?.State != "SUCCEEDED")
        {
            var errorMessage = result.Status?.Error?.Message ?? "Unknown error";
            _logger.LogError("Databricks SQL query failed. State={State} Error={Error}",
                result.Status?.State, errorMessage);
            throw new InvalidOperationException($"Databricks SQL query failed: {errorMessage}");
        }

        return MapResultToRows(result);
    }

    /// <inheritdoc/>
    public async Task<IReadOnlyList<T>> ExecuteQueryAsync<T>(
        string sql,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken cancellationToken = default)
        where T : class
    {
        var rows = await ExecuteQueryAsync(sql, parameters, cancellationToken);

        if (rows.Count == 0)
            return Array.Empty<T>();

        var typed = new List<T>(rows.Count);
        foreach (var row in rows)
        {
            // Round-trip through JSON: dict → JSON bytes → T
            // JsonSerializer handles camelCase / snake_case via JsonPropertyName attributes
            // and PropertyNameCaseInsensitive = true.
            var json = JsonSerializer.SerializeToUtf8Bytes(row, JsonOptions);
            var obj  = JsonSerializer.Deserialize<T>(json, JsonOptions);
            if (obj is not null)
                typed.Add(obj);
        }

        return typed;
    }

    /// <inheritdoc/>
    public async Task<T?> ExecuteScalarAsync<T>(
        string sql,
        IReadOnlyDictionary<string, object?>? parameters = null,
        CancellationToken cancellationToken = default)
    {
        var rows = await ExecuteQueryAsync(sql, parameters, cancellationToken);
        if (rows.Count == 0)
            return default;

        // Take the value of the first column in the first row
        var firstValue = rows[0].Values.FirstOrDefault();
        if (firstValue is null)
            return default;

        // Convert the string (all Databricks values arrive as string) to T
        if (typeof(T) == typeof(string))
            return (T)(object)firstValue.ToString()!;

        try
        {
            return (T)Convert.ChangeType(firstValue, typeof(T));
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex,
                "ExecuteScalarAsync: failed to convert value '{Value}' to type {Type}.",
                firstValue, typeof(T).Name);
            return default;
        }
    }

    private async Task<DatabricksStatementResponse> PollUntilCompleteAsync(
        DatabricksStatementResponse initial,
        string token,
        CancellationToken cancellationToken)
    {
        if (initial.Status?.State is "SUCCEEDED" or "FAILED" or "CANCELLED" or "CLOSED")
            return initial;

        var statementId = initial.StatementId
            ?? throw new InvalidOperationException("No statement_id returned from Databricks.");

        for (int attempt = 0; attempt < _options.MaxPollAttempts; attempt++)
        {
            await Task.Delay(_options.PollingIntervalMs, cancellationToken);

            _httpClient.DefaultRequestHeaders.Authorization =
                new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", token);

            var pollResponse = await _httpClient.GetAsync(
                $"https://{_options.Host}/api/2.0/sql/statements/{statementId}",
                cancellationToken);

            pollResponse.EnsureSuccessStatusCode();

            var polled = await pollResponse.Content.ReadFromJsonAsync<DatabricksStatementResponse>(
                JsonOptions, cancellationToken)
                ?? throw new InvalidOperationException("Null poll response from Databricks SQL API.");

            if (polled.Status?.State is "SUCCEEDED" or "FAILED" or "CANCELLED" or "CLOSED")
                return polled;

            _logger.LogDebug("Databricks statement {StatementId} state={State} (poll {Attempt}/{Max})",
                statementId, polled.Status?.State, attempt + 1, _options.MaxPollAttempts);
        }

        throw new TimeoutException($"Databricks SQL statement {statementId} did not complete within the allotted polling window.");
    }

    private static IReadOnlyList<IReadOnlyDictionary<string, object?>> MapResultToRows(
        DatabricksStatementResponse response)
    {
        var schema = response.Manifest?.Schema?.Columns;
        var dataArray = response.Result?.DataArray;

        if (schema is null || dataArray is null)
            return Array.Empty<IReadOnlyDictionary<string, object?>>();

        var columnNames = schema.Select(c => c.Name ?? string.Empty).ToArray();

        return dataArray
            .Select(row =>
            {
                var dict = new Dictionary<string, object?>(columnNames.Length, StringComparer.OrdinalIgnoreCase);
                for (int i = 0; i < columnNames.Length && i < row.Length; i++)
                    dict[columnNames[i]] = row[i];
                return (IReadOnlyDictionary<string, object?>)dict;
            })
            .ToList();
    }

    // ── Databricks SQL API contract objects ───────────────────────────────────
    private sealed class DatabricksStatementRequest
    {
        [JsonPropertyName("warehouse_id")]   public string WarehouseId { get; set; } = default!;
        [JsonPropertyName("statement")]      public string Statement { get; set; } = default!;
        [JsonPropertyName("wait_timeout")]   public string? WaitTimeout { get; set; }
        [JsonPropertyName("on_wait_timeout")]public string? OnWaitTimeout { get; set; }
        [JsonPropertyName("parameters")]     public DatabricksParameter[]? Parameters { get; set; }
    }

    private sealed class DatabricksParameter
    {
        [JsonPropertyName("name")]  public string Name { get; set; } = default!;
        [JsonPropertyName("value")] public DatabricksParameterValue Value { get; set; } = default!;
    }

    private sealed class DatabricksParameterValue
    {
        [JsonPropertyName("value")] public string Value { get; set; } = default!;
        [JsonPropertyName("type")]  public string Type { get; set; } = "STRING";
    }

    private sealed class DatabricksStatementResponse
    {
        [JsonPropertyName("statement_id")] public string? StatementId { get; set; }
        [JsonPropertyName("status")]       public DatabricksStatus? Status { get; set; }
        [JsonPropertyName("manifest")]     public DatabricksManifest? Manifest { get; set; }
        [JsonPropertyName("result")]       public DatabricksResult? Result { get; set; }
    }

    private sealed class DatabricksStatus
    {
        [JsonPropertyName("state")] public string? State { get; set; }
        [JsonPropertyName("error")] public DatabricksError? Error { get; set; }
    }

    private sealed class DatabricksError
    {
        [JsonPropertyName("error_code")] public string? ErrorCode { get; set; }
        [JsonPropertyName("message")]    public string? Message { get; set; }
    }

    private sealed class DatabricksManifest
    {
        [JsonPropertyName("schema")] public DatabricksSchema? Schema { get; set; }
    }

    private sealed class DatabricksSchema
    {
        [JsonPropertyName("columns")] public DatabricksColumn[]? Columns { get; set; }
    }

    private sealed class DatabricksColumn
    {
        [JsonPropertyName("name")]     public string? Name { get; set; }
        [JsonPropertyName("type_name")]public string? TypeName { get; set; }
    }

    private sealed class DatabricksResult
    {
        [JsonPropertyName("data_array")] public string[][]? DataArray { get; set; }
    }
}
