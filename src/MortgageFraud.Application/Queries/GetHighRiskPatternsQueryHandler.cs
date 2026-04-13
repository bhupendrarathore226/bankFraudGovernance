using MediatR;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Contracts.Responses;
using Microsoft.Extensions.Logging;

namespace MortgageFraud.Application.Queries;

public sealed class GetHighRiskPatternsQueryHandler : IRequestHandler<GetHighRiskPatternsQuery, HighRiskPatternResponse>
{
    // Parameterised query prevents injection; :limit is a named parameter in Databricks SQL
    private const string Sql = @"
        SELECT pattern_id, pattern_type, occurrence_count, risk_score, detected_at, description
        FROM   gold.high_risk_patterns
        WHERE  risk_score >= 0.7
        ORDER BY detected_at DESC
        LIMIT  :limit";

    private readonly IDatabricksSqlClient _databricks;
    private readonly ILogger<GetHighRiskPatternsQueryHandler> _logger;

    public GetHighRiskPatternsQueryHandler(
        IDatabricksSqlClient databricks,
        ILogger<GetHighRiskPatternsQueryHandler> logger)
    {
        _databricks = databricks;
        _logger = logger;
    }

    public async Task<HighRiskPatternResponse> Handle(GetHighRiskPatternsQuery request, CancellationToken cancellationToken)
    {
        var limit = Math.Clamp(request.Limit, 1, 500);

        var rows = await _databricks.ExecuteQueryAsync(
            Sql,
            new Dictionary<string, object?> { ["limit"] = limit },
            cancellationToken);

        var patterns = rows.Select(row => new HighRiskPatternDto
        {
            PatternId = ParseString(row, "pattern_id"),
            PatternType = ParseString(row, "pattern_type"),
            OccurrenceCount = ParseLong(row, "occurrence_count"),
            RiskScore = ParseDouble(row, "risk_score"),
            DetectedAt = ParseDateTime(row, "detected_at"),
            Description = ParseString(row, "description")
        }).ToList();

        _logger.LogInformation("Retrieved {Count} high-risk patterns from Databricks Gold table.", patterns.Count);

        return new HighRiskPatternResponse { Patterns = patterns };
    }

    private static string ParseString(IReadOnlyDictionary<string, object?> row, string key)
        => row.TryGetValue(key, out var val) ? val?.ToString() ?? string.Empty : string.Empty;

    private static long ParseLong(IReadOnlyDictionary<string, object?> row, string key)
        => row.TryGetValue(key, out var val) && val is not null && long.TryParse(val.ToString(), out var result) ? result : 0L;

    private static double ParseDouble(IReadOnlyDictionary<string, object?> row, string key)
        => row.TryGetValue(key, out var val) && val is not null && double.TryParse(val.ToString(), out var result) ? result : 0.0;

    private static DateTime ParseDateTime(IReadOnlyDictionary<string, object?> row, string key)
        => row.TryGetValue(key, out var val) && val is not null && DateTime.TryParse(val.ToString(), out var result) ? result : DateTime.MinValue;
}
