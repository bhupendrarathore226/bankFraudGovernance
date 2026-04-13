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

namespace MortgageFraud.API.Controllers.v2;

/// <summary>
/// v2: Combined rules + ML scoring. Adds TriggeredRules to the response.
/// </summary>
[ApiController]
[ApiVersion("2.0")]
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

    /// <summary>Submit a new mortgage application for real-time fraud evaluation (v2: rules + ML).</summary>
    /// <response code="201">Application submitted with combined fraud decision including ML score.</response>
    /// <response code="422">Validation failure.</response>
    [HttpPost]
    [ProducesResponseType(typeof(FraudDecisionResponse), StatusCodes.Status201Created)]
    [ProducesResponseType(typeof(ApiErrorResponse), StatusCodes.Status422UnprocessableEntity)]
    public async Task<IActionResult> SubmitApplication(
        [FromBody] SubmitApplicationRequest request,
        CancellationToken cancellationToken)
    {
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

        // v2 includes IsMlScorePending and TriggeredRules in the response
        var response = new FraudDecisionResponse
        {
            ApplicationId = result.ApplicationId,
            RiskBand = result.Decision.RiskBand.ToString(),
            FinalScore = result.Decision.FinalScore,
            Explanation = result.Decision.Explanation,
            RequiresManualReview = result.Decision.RequiresManualReview,
            IsMlScorePending = result.Decision.IsMlScorePending
        };

        return CreatedAtAction(
            nameof(GetFraudScore),
            new { version = "2", id = result.ApplicationId },
            response);
    }

    /// <summary>Retrieve the persisted fraud score for an application (v2).</summary>
    [HttpGet("{id:guid}/fraud-score")]
    [ProducesResponseType(typeof(FraudScoreResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> GetFraudScore(Guid id, CancellationToken cancellationToken)
    {
        var result = await _mediator.Send(new GetFraudScoreQuery(id), cancellationToken);

        return result is null ? NotFound() : Ok(result);
    }

    /// <summary>Retrieve the full audit trail for an application (v2).</summary>
    [HttpGet("{id:guid}/audit-trail")]
    [ProducesResponseType(typeof(AuditTrailResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> GetAuditTrail(Guid id, CancellationToken cancellationToken)
    {
        var result = await _mediator.Send(new GetAuditTrailQuery(id), cancellationToken);

        return result is null ? NotFound() : Ok(result);
    }
}
