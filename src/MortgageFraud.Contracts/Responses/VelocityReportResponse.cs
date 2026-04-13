namespace MortgageFraud.Contracts.Responses;

public sealed class VelocityReportResponse
{
    public IReadOnlyList<VelocityMetricDto> Metrics { get; init; } = Array.Empty<VelocityMetricDto>();
    public DateTime GeneratedAt { get; init; } = DateTime.UtcNow;
}

public sealed class VelocityMetricDto
{
    /// <summary>Anonymised SSN hash prefix (first 8 chars) for reference.</summary>
    public string SsnHashPrefix { get; init; } = default!;
    public long ApplicationCount { get; init; }
    public int TimeWindowMinutes { get; init; }
    public long MaxApplicationsPerHour { get; init; }
    public DateTime LastDetectedAt { get; init; }
    public string RiskSeverity { get; init; } = default!;
}
