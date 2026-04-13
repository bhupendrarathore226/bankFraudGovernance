using System.Net.Http.Json;
using System.Text.Json;
using Azure;
using Azure.Data.Tables;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Functions.Models;

namespace MortgageFraud.Functions.Functions;

/// <summary>
/// Timer-triggered Azure Function that polls the Delta Lake gold table
/// <c>gold.fraud_score_history</c> for new HIGH-risk fraud decisions using
/// Change Data Feed (CDF) and dispatches them to the internal fraud-alerts
/// webhook.
///
/// Watermark strategy
/// ------------------
/// The last-processed CDF commit version is persisted in Azure Table Storage
/// (table: <c>watermarks</c>, PartitionKey: <c>cdf</c>, RowKey: <c>fraud_score_history</c>).
/// On each invocation the function:
///   1. Reads the stored watermark (defaults to -1 on first run).
///   2. Queries <c>table_changes('gold.fraud_score_history', :start_version)</c>
///      for INSERT/UPDATE rows where <c>risk_band = 'HIGH'</c>.
///   3. POSTs each alert to the webhook as a <see cref="FraudAlertPayload"/> JSON body.
///   4. Advances the watermark to <c>MAX(_commit_version)</c> only after all
///      POSTs succeed or are explicitly skipped due to a non-retryable error.
///
/// Idempotency
/// -----------
/// Each <see cref="FraudAlertPayload"/> carries the originating
/// <c>_commit_version</c>.  Consumers MUST deduplicate on
/// (ApplicationId, CommitVersion).  The watermark ensures we never replay
/// already-processed commit ranges even after a function restart.
/// </summary>
public sealed class CdfWebhookFunction
{
    private const string WatemarksTable = "watermarks";
    private const string WatermarkPartitionKey = "cdf";
    private const string WatermarkRowKey = "fraud_score_history";

    private const string CdfQuery = """
        SELECT
            application_id,
            ssn_hash,
            risk_band,
            final_score,
            ml_score,
            rules_score,
            triggered_rules,
            decision_timestamp,
            model_version,
            _commit_version  AS commit_version,
            _commit_timestamp AS commit_timestamp
        FROM table_changes('gold.fraud_score_history', :start_version)
        WHERE _change_type IN ('insert', 'update_postimage')
          AND risk_band = 'HIGH'
        ORDER BY _commit_version ASC
        """;

    private readonly IDatabricksSqlClient _databricks;
    private readonly TableServiceClient _tableService;
    private readonly IHttpClientFactory _httpFactory;
    private readonly ILogger<CdfWebhookFunction> _logger;
    private readonly string _webhookApiKey;

    public CdfWebhookFunction(
        IDatabricksSqlClient databricks,
        TableServiceClient tableService,
        IHttpClientFactory httpFactory,
        IConfiguration configuration,
        ILogger<CdfWebhookFunction> logger)
    {
        _databricks     = databricks;
        _tableService   = tableService;
        _httpFactory    = httpFactory;
        _logger         = logger;
        _webhookApiKey  = configuration["FraudAlerts:ApiKey"]
            ?? throw new InvalidOperationException(
                "Required configuration 'FraudAlerts:ApiKey' is missing.");
    }

    // ---------------------------------------------------------------
    // Timer trigger — every 5 minutes
    // ---------------------------------------------------------------

    [Function(nameof(CdfWebhookFunction))]
    public async Task RunAsync(
        [TimerTrigger("0 */5 * * * *")] TimerInfo timer,
        CancellationToken cancellationToken)
    {
        _logger.LogInformation(
            "CdfWebhookFunction started. IsPastDue={IsPastDue}", timer.IsPastDue);

        TableClient tableClient = await EnsureTableExistsAsync(cancellationToken);

        WatermarkEntity watermark = await ReadWatermarkAsync(tableClient, cancellationToken);
        long startVersion         = watermark.LastProcessedVersion + 1;

        _logger.LogInformation(
            "Reading CDF changes for gold.fraud_score_history starting from version {Start}",
            startVersion);

        IReadOnlyList<CdfRow> rows;
        try
        {
            rows = await _databricks.ExecuteQueryAsync<CdfRow>(
                sql: CdfQuery,
                parameters: new Dictionary<string, object?>
                {
                    ["start_version"] = (long)startVersion
                },
                cancellationToken: cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "CdfWebhookFunction: Databricks CDF query failed for start_version={V}. " +
                "Watermark NOT advanced.", startVersion);
            return;   // do not advance watermark — will retry on next schedule
        }

        if (rows.Count == 0)
        {
            _logger.LogInformation(
                "CdfWebhookFunction: no HIGH-risk changes since version {V}.", startVersion);
            return;
        }

        _logger.LogInformation(
            "CdfWebhookFunction: dispatching {Count} HIGH-risk alerts.", rows.Count);

        int dispatched    = 0;
        long maxVersion   = watermark.LastProcessedVersion;
        DateTimeOffset maxTs = watermark.LastProcessedTimestamp;

        using HttpClient httpClient = _httpFactory.CreateClient("FraudAlertsWebhook");
        httpClient.DefaultRequestHeaders.Add("X-Api-Key", _webhookApiKey);

        foreach (CdfRow row in rows)
        {
            cancellationToken.ThrowIfCancellationRequested();

            FraudAlertPayload payload = MapToPayload(row);

            bool ok = await PostAlertAsync(httpClient, payload, cancellationToken);

            if (ok)
            {
                dispatched++;
                if (row.CommitVersion > maxVersion)
                {
                    maxVersion = row.CommitVersion;
                    maxTs      = row.CommitTimestamp;
                }
            }
            else
            {
                // Non-retryable failure (Polly exhausted retries).
                // Stop here; advance watermark only up to the last success so
                // the failed row is replayed on the next invocation.
                _logger.LogWarning(
                    "CdfWebhookFunction: stopping dispatch loop at commit_version={V} " +
                    "due to non-retryable POST failure.", row.CommitVersion);
                break;
            }
        }

        // Only save the watermark if we actually processed at least one row
        if (maxVersion > watermark.LastProcessedVersion)
        {
            watermark.LastProcessedVersion   = maxVersion;
            watermark.LastProcessedTimestamp = maxTs;
            watermark.LastRunAt              = DateTimeOffset.UtcNow;
            watermark.LastRunAlertCount      = dispatched;
            await SaveWatermarkAsync(tableClient, watermark, cancellationToken);
        }

        _logger.LogInformation(
            "CdfWebhookFunction finished. Dispatched={Dispatched}, " +
            "NewWatermark={Watermark}", dispatched, maxVersion);
    }

    // ---------------------------------------------------------------
    // Private helpers
    // ---------------------------------------------------------------

    private async Task<TableClient> EnsureTableExistsAsync(CancellationToken ct)
    {
        TableClient tableClient = _tableService.GetTableClient(WatemarksTable);
        await tableClient.CreateIfNotExistsAsync(ct);
        return tableClient;
    }

    private async Task<WatermarkEntity> ReadWatermarkAsync(
        TableClient tableClient, CancellationToken ct)
    {
        try
        {
            Response<WatermarkEntity> response = await tableClient.GetEntityAsync<WatermarkEntity>(
                partitionKey: WatermarkPartitionKey,
                rowKey: WatermarkRowKey,
                cancellationToken: ct);

            return response.Value;
        }
        catch (RequestFailedException ex) when (ex.Status == 404)
        {
            _logger.LogInformation(
                "CdfWebhookFunction: no existing watermark found — starting from version 0.");

            return new WatermarkEntity
            {
                PartitionKey          = WatermarkPartitionKey,
                RowKey                = WatermarkRowKey,
                LastProcessedVersion  = -1L,
            };
        }
    }

    private async Task SaveWatermarkAsync(
        TableClient tableClient, WatermarkEntity watermark, CancellationToken ct)
    {
        await tableClient.UpsertEntityAsync(watermark, TableUpdateMode.Replace, ct);

        _logger.LogInformation(
            "Watermark saved: PartitionKey={PK}, RowKey={RK}, " +
            "LastProcessedVersion={V}, LastRunAlertCount={N}",
            watermark.PartitionKey, watermark.RowKey,
            watermark.LastProcessedVersion, watermark.LastRunAlertCount);
    }

    private async Task<bool> PostAlertAsync(
        HttpClient httpClient, FraudAlertPayload payload, CancellationToken ct)
    {
        try
        {
            HttpResponseMessage response = await httpClient.PostAsJsonAsync(
                "/internal/fraud-alerts",
                payload,
                new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase },
                cancellationToken: ct);

            if (response.IsSuccessStatusCode)
            {
                _logger.LogDebug(
                    "Alert accepted: ApplicationId={Id}, CommitVersion={V}",
                    payload.ApplicationId, payload.CommitVersion);
                return true;
            }

            // 4xx — non-retryable client error; log and signal failure
            _logger.LogError(
                "POST /internal/fraud-alerts returned HTTP {Status} for " +
                "ApplicationId={Id}. Body: {Body}",
                (int)response.StatusCode,
                payload.ApplicationId,
                await response.Content.ReadAsStringAsync(ct));

            return false;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "PostAlertAsync: unhandled exception for ApplicationId={Id}",
                payload.ApplicationId);
            return false;
        }
    }

    private static FraudAlertPayload MapToPayload(CdfRow row) =>
        new()
        {
            ApplicationId     = row.ApplicationId,
            SsnHash           = row.SsnHash,
            RiskBand          = row.RiskBand,
            FinalScore        = row.FinalScore,
            MlScore           = row.MlScore,
            RulesScore        = row.RulesScore,
            TriggeredRules    = row.TriggeredRules,
            DecisionTimestamp = row.DecisionTimestamp,
            ModelVersion      = row.ModelVersion,
            CommitVersion     = row.CommitVersion,
        };

    // ---------------------------------------------------------------
    // Internal DTO — maps columns returned by CdfQuery
    // ---------------------------------------------------------------

    private sealed class CdfRow
    {
        [System.Text.Json.Serialization.JsonPropertyName("application_id")]
        public Guid ApplicationId { get; init; }

        [System.Text.Json.Serialization.JsonPropertyName("ssn_hash")]
        public string SsnHash { get; init; } = string.Empty;

        [System.Text.Json.Serialization.JsonPropertyName("risk_band")]
        public string RiskBand { get; init; } = string.Empty;

        [System.Text.Json.Serialization.JsonPropertyName("final_score")]
        public decimal FinalScore { get; init; }

        [System.Text.Json.Serialization.JsonPropertyName("ml_score")]
        public decimal MlScore { get; init; }

        [System.Text.Json.Serialization.JsonPropertyName("rules_score")]
        public decimal RulesScore { get; init; }

        [System.Text.Json.Serialization.JsonPropertyName("triggered_rules")]
        public string TriggeredRules { get; init; } = string.Empty;

        [System.Text.Json.Serialization.JsonPropertyName("decision_timestamp")]
        public DateTimeOffset DecisionTimestamp { get; init; }

        [System.Text.Json.Serialization.JsonPropertyName("model_version")]
        public string ModelVersion { get; init; } = string.Empty;

        [System.Text.Json.Serialization.JsonPropertyName("commit_version")]
        public long CommitVersion { get; init; }

        [System.Text.Json.Serialization.JsonPropertyName("commit_timestamp")]
        public DateTimeOffset CommitTimestamp { get; init; }
    }
}
