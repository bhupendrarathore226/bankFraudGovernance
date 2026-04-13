using Azure.Identity;
using Azure.Messaging.ServiceBus;
using Azure.Security.KeyVault.Secrets;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Http.Resilience;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Infrastructure.Cache;
using MortgageFraud.Infrastructure.Http;
using MortgageFraud.Infrastructure.Messaging;
using MortgageFraud.Infrastructure.Persistence;
using MortgageFraud.Infrastructure.Persistence.Repositories;
using MortgageFraud.Infrastructure.Security;
using Polly;
using StackExchange.Redis;
using System.Net;

namespace MortgageFraud.Infrastructure;

public static class DependencyInjection
{
    public static IServiceCollection AddInfrastructure(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        AddPersistence(services, configuration);
        AddRedis(services, configuration);
        AddServiceBus(services, configuration);
        AddDatabricksHttpClient(services, configuration);
        AddSecurity(services, configuration);
        AddBackgroundServices(services);

        return services;
    }

    private static void AddPersistence(IServiceCollection services, IConfiguration configuration)
    {
        services.AddDbContext<ApplicationDbContext>(options =>
        {
            options.UseSqlServer(
                configuration.GetConnectionString("SqlServer"),
                sqlOptions =>
                {
                    sqlOptions.EnableRetryOnFailure(
                        maxRetryCount: 5,
                        maxRetryDelay: TimeSpan.FromSeconds(30),
                        errorNumbersToAdd: null);
                    sqlOptions.CommandTimeout(60);
                });
        });

        services.AddScoped<IUnitOfWork>(sp => sp.GetRequiredService<ApplicationDbContext>());
        services.AddScoped<IMortgageApplicationRepository, MortgageApplicationRepository>();
        services.AddScoped<IOutboxRepository, OutboxRepository>();
        services.AddScoped<IAuditTrailRepository, AuditTrailRepository>();
        services.AddScoped<IFraudDecisionRepository, FraudDecisionRepository>();
    }

    private static void AddRedis(IServiceCollection services, IConfiguration configuration)
    {
        var redisConnectionString = configuration.GetConnectionString("Redis")
            ?? throw new InvalidOperationException("Redis connection string is required.");

        services.AddSingleton<IConnectionMultiplexer>(_ =>
            ConnectionMultiplexer.Connect(redisConnectionString));

        services.AddScoped<IFraudScoreCache, RedisFraudScoreCache>();
    }

    private static void AddServiceBus(IServiceCollection services, IConfiguration configuration)
    {
        var serviceBusNamespace = configuration["ServiceBus:FullyQualifiedNamespace"]
            ?? throw new InvalidOperationException("ServiceBus:FullyQualifiedNamespace is required.");
        var topicName = configuration["ServiceBus:TopicName"]
            ?? throw new InvalidOperationException("ServiceBus:TopicName is required.");

        // Detect unfilled template placeholders (e.g. "{dev-servicebus}.servicebus.windows.net").
        // In local development the namespace may not yet be configured; fall back to a no-op
        // publisher so the application starts without Azure credentials.
        if (serviceBusNamespace.Contains('{'))
        {
            services.AddScoped<IEventPublisher, NullEventPublisher>();
            return;
        }

        // Use Managed Identity for Service Bus authentication
        services.AddSingleton(_ =>
        {
            var client = new ServiceBusClient(serviceBusNamespace, new DefaultAzureCredential());
            return client.CreateSender(topicName);
        });

        services.AddScoped<IEventPublisher, ServiceBusEventPublisher>();
    }

    private static void AddDatabricksHttpClient(IServiceCollection services, IConfiguration configuration)
    {
        services.Configure<DatabricksOptions>(configuration.GetSection("Databricks"));

        // DatabricksTokenProvider as singleton (token cache is per-process)
        services.AddSingleton(sp =>
        {
            var credential = new DefaultAzureCredential();
            var logger = sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<DatabricksTokenProvider>>();
            return new DatabricksTokenProvider(credential, logger);
        });

        // Named HttpClient with Polly resilience pipeline
        // Retry: 3 attempts, exponential backoff (2s, 4s, 8s), only on 503 / 429
        // Circuit Breaker: open after 50%+ failures in 30s window (min 5 requests), half-open after 60s
        services.AddHttpClient<IDatabricksSqlClient, DatabricksSqlClient>()
            .AddResilienceHandler("DatabricksSqlClient", builder =>
            {
                builder.AddRetry(new HttpRetryStrategyOptions
                {
                    MaxRetryAttempts = 3,
                    BackoffType = DelayBackoffType.Exponential,
                    Delay = TimeSpan.FromSeconds(2),
                    UseJitter = true,
                    ShouldHandle = new PredicateBuilder<HttpResponseMessage>()
                        .HandleResult(r =>
                            r.StatusCode == HttpStatusCode.ServiceUnavailable ||   // 503
                            r.StatusCode == (HttpStatusCode)429)                   // 429 Too Many Requests
                        .Handle<HttpRequestException>()
                });

                builder.AddCircuitBreaker(new HttpCircuitBreakerStrategyOptions
                {
                    SamplingDuration = TimeSpan.FromSeconds(30),
                    MinimumThroughput = 5,       // At least 5 requests in sampling window
                    FailureRatio = 0.5,          // Open when ≥50% of requests fail
                    BreakDuration = TimeSpan.FromSeconds(60),   // Half-open after 60s
                    ShouldHandle = new PredicateBuilder<HttpResponseMessage>()
                        .HandleResult(r =>
                            r.StatusCode == HttpStatusCode.ServiceUnavailable ||
                            r.StatusCode == (HttpStatusCode)429)
                        .Handle<HttpRequestException>()
                });
            });
    }

    private static void AddSecurity(IServiceCollection services, IConfiguration configuration)
    {
        var keyVaultUri = configuration["KeyVault:Uri"]
            ?? throw new InvalidOperationException("KeyVault:Uri is required.");
        var ssnSecretName = configuration["KeyVault:SsnHmacSecretName"] ?? "ssn-hmac-key";

        // SecretClient uses Managed Identity
        services.AddSingleton(_ => new SecretClient(new Uri(keyVaultUri), new DefaultAzureCredential()));

        services.AddSingleton<ISsnHashingService>(sp =>
        {
            var secretClient = sp.GetRequiredService<SecretClient>();
            return new SsnHashingService(secretClient, ssnSecretName);
        });
    }

    private static void AddBackgroundServices(IServiceCollection services)
    {
        services.AddHostedService<OutboxRelayService>();
    }
}
