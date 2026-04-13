using Azure;
using Azure.Data.Tables;

namespace MortgageFraud.Functions.Models;

/// <summary>
/// Azure Table Storage entity that tracks the last processed CDF version
/// for each gold Delta table consumed by the CDF webhook function.
/// </summary>
/// <remarks>
/// PartitionKey = "cdf"
/// RowKey       = "{table_name}"  e.g. "fraud_score_history"
/// </remarks>
public sealed class WatermarkEntity : ITableEntity
{
    // ---------------------------------------------------------------
    // ITableEntity — required by the Azure.Data.Tables SDK
    // ---------------------------------------------------------------

    /// <inheritdoc />
    public string PartitionKey { get; set; } = "cdf";

    /// <inheritdoc />
    public string RowKey { get; set; } = string.Empty;

    /// <inheritdoc />
    public DateTimeOffset? Timestamp { get; set; }

    /// <inheritdoc />
    public ETag ETag { get; set; } = ETag.All;

    // ---------------------------------------------------------------
    // Watermark fields
    // ---------------------------------------------------------------

    /// <summary>
    /// The highest CDF <c>_commit_version</c> that has been fully processed
    /// by the webhook function.  Set to -1 when no records have been processed yet.
    /// </summary>
    public long LastProcessedVersion { get; set; } = -1L;

    /// <summary>
    /// The <c>_commit_timestamp</c> of the last processed CDF change record.
    /// Stored for auditing purposes; watermark decisions use <see cref="LastProcessedVersion"/>.
    /// </summary>
    public DateTimeOffset LastProcessedTimestamp { get; set; } = DateTimeOffset.MinValue;

    /// <summary>
    /// Wall-clock UTC time of the last successful function execution that
    /// advanced the watermark.
    /// </summary>
    public DateTimeOffset LastRunAt { get; set; } = DateTimeOffset.MinValue;

    /// <summary>
    /// Number of HIGH-risk alerts dispatched in the last function run.
    /// Useful for operational dashboards.
    /// </summary>
    public int LastRunAlertCount { get; set; }
}
