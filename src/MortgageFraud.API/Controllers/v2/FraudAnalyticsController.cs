using Asp.Versioning;
using MediatR;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using MortgageFraud.Application.Queries;
using MortgageFraud.Contracts.Responses;

namespace MortgageFraud.API.Controllers.v2;

/// <summary>
/// v2 analytics endpoints that query Databricks Gold Delta Lake tables.
/// These endpoints require elevated permissions (fraud-analyst role).
/// </summary>
[ApiController]
[ApiVersion("2.0")]
[Route("api/v{version:apiVersion}/analytics")]
[Authorize(Policy = "FraudAnalyst")]
public sealed class FraudAnalyticsController : ControllerBase
{
    private readonly IMediator _mediator;

    public FraudAnalyticsController(IMediator mediator)
    {
        _mediator = mediator;
    }

    /// <summary>
    /// Returns the top N high-risk fraud patterns detected by the Databricks ML pipeline
    /// from the Gold Delta table (gold.high_risk_patterns).
    /// </summary>
    /// <param name="limit">Maximum number of patterns to return (1–500, default 50).</param>
    [HttpGet("high-risk-patterns")]
    [ProducesResponseType(typeof(HighRiskPatternResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(typeof(ApiErrorResponse), StatusCodes.Status502BadGateway)]
    public async Task<IActionResult> GetHighRiskPatterns(
        [FromQuery] int limit = 50,
        CancellationToken cancellationToken = default)
    {
        var result = await _mediator.Send(new GetHighRiskPatternsQuery(limit), cancellationToken);
        return Ok(result);
    }

    /// <summary>
    /// Returns velocity metrics from the Gold Delta table (gold.velocity_metrics).
    /// Useful for identifying coordinated application storms within a rolling window.
    /// </summary>
    /// <param name="windowMinutes">Time window in minutes for velocity aggregation (1–1440, default 60).</param>
    /// <param name="limit">Maximum rows to return (1–1000, default 100).</param>
    [HttpGet("velocity-report")]
    [ProducesResponseType(typeof(VelocityReportResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(typeof(ApiErrorResponse), StatusCodes.Status502BadGateway)]
    public async Task<IActionResult> GetVelocityReport(
        [FromQuery] int windowMinutes = 60,
        [FromQuery] int limit = 100,
        CancellationToken cancellationToken = default)
    {
        var result = await _mediator.Send(new GetVelocityReportQuery(windowMinutes, limit), cancellationToken);
        return Ok(result);
    }
}
