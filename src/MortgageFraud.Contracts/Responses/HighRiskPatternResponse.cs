namespace MortgageFraud.Contracts.Responses;

public sealed class HighRiskPatternResponse
{
    public IReadOnlyList<HighRiskPatternDto> Patterns { get; init; } = Array.Empty<HighRiskPatternDto>();
    public DateTime GeneratedAt { get; init; } = DateTime.UtcNow;
}

public sealed class HighRiskPatternDto
{
    public string PatternId { get; init; } = default!;
    public string PatternType { get; init; } = default!;
    public long OccurrenceCount { get; init; }
    public double RiskScore { get; init; }
    public DateTime DetectedAt { get; init; }
    public string Description { get; init; } = default!;
}
