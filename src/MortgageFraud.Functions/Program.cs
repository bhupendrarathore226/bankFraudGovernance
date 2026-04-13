using Azure.Data.Tables;
using Azure.Identity;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MortgageFraud.Infrastructure;

var host = new HostBuilder()
    .ConfigureFunctionsWebApplication()
    .ConfigureAppConfiguration((ctx, cfg) =>
    {
        // local.settings.json is excluded from publish — Azure App Settings override at runtime
        cfg.AddJsonFile("local.settings.json", optional: true, reloadOnChange: false);
        cfg.AddEnvironmentVariables();
    })
    .ConfigureServices((ctx, services) =>
    {
        IConfiguration config = ctx.Configuration;

        // ---------------------------------------------------------------
        // Application Insights
        // ---------------------------------------------------------------
        services.AddApplicationInsightsTelemetryWorkerService();
        services.ConfigureFunctionsApplicationInsights();

        // ---------------------------------------------------------------
        // Azure Table Storage client for watermark persistence
        // ---------------------------------------------------------------
        string tableStorageConn = config["AzureTableStorage:ConnectionString"]
            ?? throw new InvalidOperationException(
                "Required configuration 'AzureTableStorage:ConnectionString' is missing.");

        services.AddSingleton(_ => new TableServiceClient(tableStorageConn));

        // ---------------------------------------------------------------
        // Databricks SQL client (DatabricksSqlClient + DatabricksTokenProvider)
        // via the shared Infrastructure DI extension
        // ---------------------------------------------------------------
        services.AddInfrastructure(config);

        // ---------------------------------------------------------------
        // Typed HttpClient for posting fraud alerts to the internal webhook
        // ---------------------------------------------------------------
        services
            .AddHttpClient("FraudAlertsWebhook", (sp, client) =>
            {
                string baseUrl = config["FraudAlerts:WebhookBaseUrl"]
                    ?? throw new InvalidOperationException(
                        "Required configuration 'FraudAlerts:WebhookBaseUrl' is missing.");

                client.BaseAddress = new Uri(baseUrl);
                client.DefaultRequestHeaders.Add("Accept", "application/json");
            })
            .AddStandardResilienceHandler();   // default retry + circuit-breaker

        // ---------------------------------------------------------------
        // Logging minimum level: suppress noisy Azure SDK INFO traces
        // ---------------------------------------------------------------
        services.Configure<LoggerFilterOptions>(opts =>
        {
            opts.AddFilter("Azure.Core", LogLevel.Warning);
            opts.AddFilter("Azure.Identity", LogLevel.Warning);
        });
    })
    .Build();

await host.RunAsync();
