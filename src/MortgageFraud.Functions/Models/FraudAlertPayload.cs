namespace MortgageFraud.Functions.Models;

/// <summary>
/// POST body sent to the internal fraud-alerts webhook endpoint
/// for each newly detected HIGH-risk mortgage application.
/// </summary>
public sealed record FraudAlertPayload
{
    /// <summary>Unique mortgage application identifier.</summary>
    public required Guid ApplicationId { get; init; }

    /// <summary>HMAC-SHA256 hash of the applicant's SSN (never the raw value).</summary>
    public required string SsnHash { get; init; }

    /// <summary>Risk classification band: HIGH | MEDIUM | LOW | PASS.</summary>
    public required string RiskBand { get; init; }

    /// <summary>Weighted composite score in [0, 1] combining ML and rule signals.</summary>
    public required decimal FinalScore { get; init; }

    /// <summary>Raw MLflow model output score in [0, 1].</summary>
    public required decimal MlScore { get; init; }

    /// <summary>Aggregated rule-engine score in [0, 1].</summary>
    public required decimal RulesScore { get; init; }

    /// <summary>Comma-separated list of rule names that fired (from gold layer).</summary>
    public required string TriggeredRules { get; init; }

    /// <summary>UTC timestamp of the original fraud-decision event in the gold layer.</summary>
    public required DateTimeOffset DecisionTimestamp { get; init; }

    /// <summary>
    /// MLflow registered-model version string used to produce <see cref="MlScore"/>.
    /// Example: <c>MortgageFraudDetector/v7</c>.
    /// </summary>
    public required string ModelVersion { get; init; }

    /// <summary>
    /// CDF <c>_commit_version</c> of the gold table row that triggered this alert.
    /// Included for idempotency checks — duplicate alerts with the same
    /// ApplicationId + CommitVersion MUST be deduplicated by the consumer.
    /// </summary>
    public required long CommitVersion { get; init; }
}
