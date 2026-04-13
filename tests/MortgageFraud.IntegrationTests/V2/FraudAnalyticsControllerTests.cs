using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using FluentAssertions;
using MortgageFraud.IntegrationTests.Infrastructure;
using Xunit;

namespace MortgageFraud.IntegrationTests.V2;

/// <summary>
/// Integration tests for v2 FraudAnalyticsController.
/// Routes: GET /api/v2/analytics/high-risk-patterns
///         GET /api/v2/analytics/velocity-report
///
/// Both endpoints require the FraudAnalyst or Admin role.
/// </summary>
public sealed class FraudAnalyticsControllerTests
    : IClassFixture<MortgageFraudWebApplicationFactory>
{
    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNameCaseInsensitive = true
    };

    private readonly MortgageFraudWebApplicationFactory _factory;

    public FraudAnalyticsControllerTests(MortgageFraudWebApplicationFactory factory)
    {
        _factory = factory;
    }

    // ── high-risk-patterns ────────────────────────────────────────────

    [Fact]
    public async Task GetHighRiskPatterns_WithFraudAnalystRole_Returns200()
    {
        using var client = _factory.CreateAuthenticatedClient(roles: new[] { "FraudAnalyst" });

        var response = await client.GetAsync("/api/v2/analytics/high-risk-patterns");

        response.StatusCode.Should().Be(HttpStatusCode.OK);
    }

    [Fact]
    public async Task GetHighRiskPatterns_WithAdminRole_Returns200()
    {
        using var client = _factory.CreateAuthenticatedClient(roles: new[] { "Admin" });

        var response = await client.GetAsync("/api/v2/analytics/high-risk-patterns");

        response.StatusCode.Should().Be(HttpStatusCode.OK);
    }

    [Fact]
    public async Task GetHighRiskPatterns_WithoutRequiredRole_Returns403()
    {
        // Authenticated but no FraudAnalyst/Admin role
        using var client = _factory.CreateAuthenticatedClient(roles: Array.Empty<string>());

        var response = await client.GetAsync("/api/v2/analytics/high-risk-patterns");

        response.StatusCode.Should().Be(HttpStatusCode.Forbidden);
    }

    [Fact]
    public async Task GetHighRiskPatterns_DefaultLimit_ReturnsValidResponse()
    {
        using var client = _factory.CreateAuthenticatedClient(roles: new[] { "FraudAnalyst" });

        var response = await client.GetAsync("/api/v2/analytics/high-risk-patterns");
        var content  = await response.Content.ReadAsStringAsync();

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        content.Should().NotBeNullOrEmpty();
    }

    [Fact]
    public async Task GetHighRiskPatterns_CustomLimit_Returns200()
    {
        using var client = _factory.CreateAuthenticatedClient(roles: new[] { "FraudAnalyst" });

        var response = await client.GetAsync("/api/v2/analytics/high-risk-patterns?limit=10");

        response.StatusCode.Should().Be(HttpStatusCode.OK);
    }

    // ── velocity-report ───────────────────────────────────────────────

    [Fact]
    public async Task GetVelocityReport_WithFraudAnalystRole_Returns200()
    {
        using var client = _factory.CreateAuthenticatedClient(roles: new[] { "FraudAnalyst" });

        var response = await client.GetAsync("/api/v2/analytics/velocity-report");

        response.StatusCode.Should().Be(HttpStatusCode.OK);
    }

    [Fact]
    public async Task GetVelocityReport_WithoutRequiredRole_Returns403()
    {
        using var client = _factory.CreateAuthenticatedClient(roles: Array.Empty<string>());

        var response = await client.GetAsync("/api/v2/analytics/velocity-report");

        response.StatusCode.Should().Be(HttpStatusCode.Forbidden);
    }

    [Fact]
    public async Task GetVelocityReport_CustomParameters_Returns200()
    {
        using var client = _factory.CreateAuthenticatedClient(roles: new[] { "FraudAnalyst" });

        var response = await client.GetAsync("/api/v2/analytics/velocity-report?windowMinutes=30&limit=50");

        response.StatusCode.Should().Be(HttpStatusCode.OK);
    }

    // ── API versioning ────────────────────────────────────────────────

    [Fact]
    public async Task AnalyticsEndpoints_NotAvailableOnV1_Returns404Or405()
    {
        using var client = _factory.CreateAuthenticatedClient(roles: new[] { "FraudAnalyst" });

        // Analytics controller is only registered on v2
        var response = await client.GetAsync("/api/v1/analytics/high-risk-patterns");

        ((int)response.StatusCode).Should().BeOneOf(new[] { 404, 405 },
            because: "analytics endpoints do not exist in API v1");
    }
}
