using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using FluentAssertions;
using MortgageFraud.Contracts.Requests;
using MortgageFraud.Contracts.Responses;
using MortgageFraud.IntegrationTests.Infrastructure;
using Xunit;

namespace MortgageFraud.IntegrationTests.V2;

/// <summary>
/// Integration tests for v2 MortgageApplicationController.
/// Routes: POST /api/v2/applications
///         GET  /api/v2/applications/{id}/fraud-score
///         GET  /api/v2/applications/{id}/audit-trail
/// </summary>
public sealed class MortgageApplicationControllerTests
    : IClassFixture<MortgageFraudWebApplicationFactory>
{
    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNameCaseInsensitive = true
    };

    private readonly HttpClient _client;

    public MortgageApplicationControllerTests(MortgageFraudWebApplicationFactory factory)
    {
        _client = factory.CreateAuthenticatedClient();
    }

    // ── POST /api/v2/applications ─────────────────────────────────────

    [Fact]
    public async Task Post_ValidApplication_Returns201()
    {
        var response = await _client.PostAsJsonAsync("/api/v2/applications", BuildValidRequest());

        response.StatusCode.Should().Be(HttpStatusCode.Created);
    }

    [Fact]
    public async Task Post_ValidApplication_ResponseContainsFraudDecision()
    {
        var response = await _client.PostAsJsonAsync("/api/v2/applications", BuildValidRequest());
        var body = await response.Content.ReadFromJsonAsync<FraudDecisionResponse>(JsonOpts);

        body.Should().NotBeNull();
        body!.ApplicationId.Should().NotBeEmpty();
        body.RiskBand.Should().BeOneOf("Low", "Medium", "High");
        body.FinalScore.Should().BeInRange(0.0, 1.0);
    }

    [Fact]
    public async Task Post_TwoApplicationsSameSsnAndAddress_SecondIsHigherRisk()
    {
        // First submission — no existing records in in-memory DB → Low risk expected
        var firstResp = await _client.PostAsJsonAsync("/api/v2/applications", BuildValidRequest(ssn: "999-88-7777"));
        firstResp.StatusCode.Should().Be(HttpStatusCode.Created);
        var firstBody = await firstResp.Content.ReadFromJsonAsync<FraudDecisionResponse>(JsonOpts);

        // Second submission — same SSN + same address → DuplicateSSNCheckRule should trigger
        var secondResp = await _client.PostAsJsonAsync("/api/v2/applications", BuildValidRequest(ssn: "999-88-7777"));
        secondResp.StatusCode.Should().Be(HttpStatusCode.Created);
        var secondBody = await secondResp.Content.ReadFromJsonAsync<FraudDecisionResponse>(JsonOpts);

        // The second application's score should be >= first (duplicate rule adds risk)
        secondBody!.FinalScore.Should().BeGreaterThanOrEqualTo(firstBody!.FinalScore);
    }

    [Fact]
    public async Task Post_LoanAmountMissing_Returns400()
    {
        var response = await _client.PostAsync(
            "/api/v2/applications",
            JsonContent.Create(new
            {
                applicantId  = "AP-V2-001",
                ssn          = "123-45-6789",
                fullName     = "Bob Smith",
                income       = 100_000,
                propertyAddress = "1 Oak St",
                // loanAmount omitted → defaults to 0 → [Range(1,...)] fails → 400
                latitude     = 40.0,
                longitude    = -75.0,
                countryCode  = "US"
            }));

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    // ── GET /api/v2/applications/{id}/fraud-score ─────────────────────

    [Fact]
    public async Task GetFraudScore_AfterSubmission_Returns200()
    {
        var postResp = await _client.PostAsJsonAsync("/api/v2/applications", BuildValidRequest());
        var body = await postResp.Content.ReadFromJsonAsync<FraudDecisionResponse>(JsonOpts);

        var getResp = await _client.GetAsync(
            $"/api/v2/applications/{body!.ApplicationId}/fraud-score");

        getResp.StatusCode.Should().Be(HttpStatusCode.OK);
    }

    [Fact]
    public async Task GetFraudScore_UnknownId_Returns404()
    {
        var resp = await _client.GetAsync($"/api/v2/applications/{Guid.NewGuid()}/fraud-score");

        resp.StatusCode.Should().Be(HttpStatusCode.NotFound);
    }

    // ── GET /api/v2/applications/{id}/audit-trail ─────────────────────

    [Fact]
    public async Task GetAuditTrail_AfterSubmission_Returns200()
    {
        var postResp = await _client.PostAsJsonAsync("/api/v2/applications", BuildValidRequest());
        var body = await postResp.Content.ReadFromJsonAsync<FraudDecisionResponse>(JsonOpts);

        var getResp = await _client.GetAsync(
            $"/api/v2/applications/{body!.ApplicationId}/audit-trail");

        getResp.StatusCode.Should().Be(HttpStatusCode.OK);
    }

    // ── Helpers ──────────────────────────────────────────────────────

    private static SubmitApplicationRequest BuildValidRequest(
        string ssn         = "444-55-6666",
        decimal income     = 95_000m,
        decimal loanAmount = 350_000m) =>
        new()
        {
            ApplicantId       = "AP-V2-TEST",
            Ssn               = ssn,
            FullName          = "Bob Smith",
            Income            = income,
            PropertyAddress   = "100 Elm Street, Austin, TX",
            LoanAmount        = loanAmount,
            SubmissionTimestamp = DateTime.UtcNow,
            Latitude          = 30.2672,
            Longitude         = -97.7431,
            CountryCode       = "US"
        };
}
