using Asp.Versioning;
using MediatR;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Mvc;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Application.Commands;
using MortgageFraud.Application.Queries;
using MortgageFraud.Contracts.Requests;
using MortgageFraud.Contracts.Responses;
using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.API.Controllers.v1;

/// <summary>
/// v1: Rules-based fraud check only (no ML scoring).
/// </summary>
[ApiController]
[ApiVersion("1.0")]
[Route("api/v{version:apiVersion}/applications")]
[Authorize]
public sealed class MortgageApplicationController : ControllerBase
{
    private readonly IMediator _mediator;
    private readonly ISsnHashingService _ssnHashingService;

    public MortgageApplicationController(IMediator mediator, ISsnHashingService ssnHashingService)
    {
        _mediator = mediator;
        _ssnHashingService = ssnHashingService;
    }

    /// <summary>Submit a new mortgage application for real-time fraud evaluation (v1: rules-based).</summary>
    /// <response code="201">Application submitted successfully. Returns combined fraud decision.</response>
    /// <response code="422">Validation failure.</response>
    [HttpPost]
    [ProducesResponseType(typeof(FraudDecisionResponse), StatusCodes.Status201Created)]
    [ProducesResponseType(typeof(ApiErrorResponse), StatusCodes.Status422UnprocessableEntity)]
    public async Task<IActionResult> SubmitApplication(
        [FromBody] SubmitApplicationRequest request,
        CancellationToken cancellationToken)
    {
        // Hash raw SSN immediately — it must not propagate into the application layer
        var ssnHash = await _ssnHashingService.HashAsync(request.Ssn, cancellationToken);

        var command = new SubmitMortgageApplicationCommand(
            ApplicantId: request.ApplicantId,
            SsnHash: ssnHash,
            FullName: request.FullName,
            Income: request.Income,
            PropertyAddress: request.PropertyAddress,
            LoanAmount: request.LoanAmount,
            SubmissionTimestamp: request.SubmissionTimestamp,
            GeoLocation: new GeoLocation(request.Latitude, request.Longitude, request.CountryCode));

        var result = await _mediator.Send(command, cancellationToken);

        var response = new FraudDecisionResponse
        {
            ApplicationId = result.ApplicationId,
            RiskBand = result.Decision.RiskBand.ToString(),
            FinalScore = result.Decision.FinalScore,
            Explanation = result.Decision.Explanation,
            RequiresManualReview = result.Decision.RequiresManualReview,
            IsMlScorePending = result.Decision.IsMlScorePending,
            TriggeredRules = Array.Empty<string>()
        };

        return CreatedAtAction(
            nameof(GetFraudScore),
            new { version = "1", id = result.ApplicationId },
            response);
    }

    /// <summary>Retrieve the persisted fraud score for an application.</summary>
    /// <response code="200">Fraud score found.</response>
    /// <response code="404">Application not found.</response>
    [HttpGet("{id:guid}/fraud-score")]
    [ProducesResponseType(typeof(FraudScoreResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> GetFraudScore(Guid id, CancellationToken cancellationToken)
    {
        var result = await _mediator.Send(new GetFraudScoreQuery(id), cancellationToken);

        return result is null ? NotFound() : Ok(result);
    }

    /// <summary>Retrieve the full audit trail for an application.</summary>
    /// <response code="200">Audit trail returned.</response>
    /// <response code="404">Application not found.</response>
    [HttpGet("{id:guid}/audit-trail")]
    [ProducesResponseType(typeof(AuditTrailResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> GetAuditTrail(Guid id, CancellationToken cancellationToken)
    {
        var result = await _mediator.Send(new GetAuditTrailQuery(id), cancellationToken);

        return result is null ? NotFound() : Ok(result);
    }
}
