using MediatR;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Contracts.Responses;
using Microsoft.Extensions.Logging;

namespace MortgageFraud.Application.Queries;

public sealed class GetVelocityReportQueryHandler : IRequestHandler<GetVelocityReportQuery, VelocityReportResponse>
{
    private const string Sql = @"
        SELECT ssn_hash_prefix, application_count, time_window_minutes,
               max_applications_per_hour, last_detected_at, risk_severity
        FROM   gold.velocity_metrics
        WHERE  time_window_minutes <= :window_minutes
        ORDER BY application_count DESC
        LIMIT  :limit";

    private readonly IDatabricksSqlClient _databricks;
    private readonly ILogger<GetVelocityReportQueryHandler> _logger;

    public GetVelocityReportQueryHandler(
        IDatabricksSqlClient databricks,
        ILogger<GetVelocityReportQueryHandler> logger)
    {
        _databricks = databricks;
        _logger = logger;
    }

    public async Task<VelocityReportResponse> Handle(GetVelocityReportQuery request, CancellationToken cancellationToken)
    {
        var windowMinutes = Math.Clamp(request.WindowMinutes, 1, 1440);
        var limit = Math.Clamp(request.Limit, 1, 1000);

        var rows = await _databricks.ExecuteQueryAsync(
            Sql,
            new Dictionary<string, object?>
            {
                ["window_minutes"] = windowMinutes,
                ["limit"] = limit
            },
            cancellationToken);

        var metrics = rows.Select(row => new VelocityMetricDto
        {
            SsnHashPrefix = ParseString(row, "ssn_hash_prefix"),
            ApplicationCount = ParseLong(row, "application_count"),
            TimeWindowMinutes = (int)ParseLong(row, "time_window_minutes"),
            MaxApplicationsPerHour = ParseLong(row, "max_applications_per_hour"),
            LastDetectedAt = ParseDateTime(row, "last_detected_at"),
            RiskSeverity = ParseString(row, "risk_severity")
        }).ToList();

        _logger.LogInformation("Retrieved {Count} velocity metrics from Databricks Gold table.", metrics.Count);

        return new VelocityReportResponse { Metrics = metrics };
    }

    private static string ParseString(IReadOnlyDictionary<string, object?> row, string key)
        => row.TryGetValue(key, out var val) ? val?.ToString() ?? string.Empty : string.Empty;

    private static long ParseLong(IReadOnlyDictionary<string, object?> row, string key)
        => row.TryGetValue(key, out var val) && val is not null && long.TryParse(val.ToString(), out var result) ? result : 0L;

    private static DateTime ParseDateTime(IReadOnlyDictionary<string, object?> row, string key)
        => row.TryGetValue(key, out var val) && val is not null && DateTime.TryParse(val.ToString(), out var result) ? result : DateTime.MinValue;
}
