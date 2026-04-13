using Azure.Messaging.ServiceBus;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Moq;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Infrastructure.Persistence;
using MortgageFraud.IntegrationTests.Infrastructure.Stubs;
using StackExchange.Redis;

namespace MortgageFraud.IntegrationTests.Infrastructure;

/// <summary>
/// Custom <see cref="WebApplicationFactory{TProgram}"/> that wires the full ASP.NET Core
/// pipeline for integration testing while replacing every external dependency:
///
/// <list type="bullet">
///   <item><see cref="ApplicationDbContext"/> → <c>UseInMemoryDatabase</c></item>
///   <item>Redis (<see cref="IConnectionMultiplexer"/>, <see cref="IFraudScoreCache"/>) → <see cref="NullFraudScoreCache"/></item>
///   <item>Azure Service Bus (<see cref="ServiceBusSender"/>, <see cref="IEventPublisher"/>) → <see cref="NullEventPublisher"/></item>
///   <item>Databricks SQL (<see cref="IDatabricksSqlClient"/>) → <see cref="StubDatabricksSqlClient"/></item>
///   <item>SSN hashing (<see cref="ISsnHashingService"/>) → <see cref="DeterministicSsnHashingService"/></item>
///   <item>JWT Bearer authentication → <see cref="TestAuthHandler"/></item>
/// </list>
///
/// Use <see cref="TestAuthHandler.Roles"/> to control the authenticated user's roles per test.
/// </summary>
public sealed class MortgageFraudWebApplicationFactory : WebApplicationFactory<Program>
{
    // Unique database name per factory instance — prevents cross-test state leaks
    private readonly string _dbName = $"IntegrationTestDb_{Guid.NewGuid():N}";

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        // Provide fake config so AddInfrastructure() does not throw
        // during the DI registration phase (before our replacements take effect)
        builder.ConfigureAppConfiguration((_, cfg) =>
        {
            cfg.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:SqlServer"]             = "Server=localhost;Database=FakeTest;",
                ["ConnectionStrings:Redis"]                 = "localhost:6379",
                ["ServiceBus:FullyQualifiedNamespace"]      = "fake.servicebus.windows.net",
                ["ServiceBus:TopicName"]                    = "fake-topic",
                ["Databricks:Host"]                         = "https://fake.azuredatabricks.net",
                ["Databricks:WarehouseId"]                  = "fake-warehouse-id",
                ["KeyVault:Uri"]                            = "https://fake.vault.azure.net/",
                ["KeyVault:SsnHmacSecretName"]              = "ssn-hmac-key",
                ["AzureAd:Authority"]                       = "https://login.microsoftonline.com/test-tenant/v2.0",
                ["AzureAd:Audience"]                       = "api://fake-audience",
                ["Cors:AllowedOrigins:0"]                   = "http://localhost:3000",
            });
        });

        builder.ConfigureTestServices(services =>
        {
            // ── 1. Replace SQL Server DbContext with InMemory ─────────────
            services.RemoveAll<DbContextOptions<ApplicationDbContext>>();
            services.RemoveAll<ApplicationDbContext>();
            services.AddDbContext<ApplicationDbContext>(opts =>
                opts.UseInMemoryDatabase(_dbName));
            // IUnitOfWork is bound to ApplicationDbContext — keep the existing scoped registration

            // ── 2. Replace Redis ──────────────────────────────────────────
            services.RemoveAll<IConnectionMultiplexer>();
            services.AddSingleton<IConnectionMultiplexer>(Mock.Of<IConnectionMultiplexer>());
            services.RemoveAll<IFraudScoreCache>();
            services.AddScoped<IFraudScoreCache, NullFraudScoreCache>();

            // ── 3. Replace Service Bus / Event Publisher ──────────────────
            services.RemoveAll<ServiceBusSender>();
            services.RemoveAll<IEventPublisher>();
            services.AddScoped<IEventPublisher, NullEventPublisher>();

            // ── 4. Replace Databricks client ──────────────────────────────
            services.RemoveAll<IDatabricksSqlClient>();
            services.AddScoped<IDatabricksSqlClient, StubDatabricksSqlClient>();

            // ── 5. Replace SSN hashing service ────────────────────────────
            services.RemoveAll<ISsnHashingService>();
            services.AddSingleton<ISsnHashingService, DeterministicSsnHashingService>();

            // ── 6. Stop background services (OutboxRelayService, etc.) ────
            services.RemoveAll<IHostedService>();

            // ── 7. Replace JWT Bearer with test auth scheme ───────────────
            services
                .AddAuthentication(opts =>
                {
                    opts.DefaultAuthenticateScheme = TestAuthHandler.SchemeName;
                    opts.DefaultChallengeScheme    = TestAuthHandler.SchemeName;
                })
                .AddScheme<AuthenticationSchemeOptions, TestAuthHandler>(
                    TestAuthHandler.SchemeName, _ => { });

            // Override the FraudAnalyst policy to use the test scheme
            services.AddAuthorization(opts =>
            {
                opts.AddPolicy("FraudAnalyst", policy =>
                    policy.RequireAssertion(ctx =>
                        ctx.User.IsInRole("FraudAnalyst") || ctx.User.IsInRole("Admin")));
            });
        });
    }

    /// <summary>
    /// Creates an <see cref="HttpClient"/> that is already authenticated as a standard user.
    /// </summary>
    public HttpClient CreateAuthenticatedClient(string[] roles = null!)
    {
        TestAuthHandler.Roles = roles ?? Array.Empty<string>();
        return CreateClient();
    }
}
