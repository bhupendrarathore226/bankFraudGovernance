namespace MortgageFraud.API.Middleware;

/// <summary>
/// HTTP request / response logging middleware that sanitises PII fields before writing
/// to the structured log. Raw SSN, income, date of birth, and full name are never logged.
/// This middleware only logs at Debug level and is intended for correlation / diagnostics.
/// </summary>
public sealed class LoggingSanitizerMiddleware
{
    // Fields that must never appear in log output
    private static readonly HashSet<string> RedactedFields = new(StringComparer.OrdinalIgnoreCase)
    {
        "ssn", "income", "dob", "dateofbirth", "fullname", "password", "creditcardnumber"
    };

    private readonly RequestDelegate _next;
    private readonly ILogger<LoggingSanitizerMiddleware> _logger;

    public LoggingSanitizerMiddleware(RequestDelegate next, ILogger<LoggingSanitizerMiddleware> logger)
    {
        _next = next;
        _logger = logger;
    }

    public async Task InvokeAsync(HttpContext context)
    {
        if (_logger.IsEnabled(LogLevel.Debug))
        {
            var sanitisedQuery = SanitiseQueryString(context.Request.QueryString.Value);
            _logger.LogDebug(
                "HTTP {Method} {Path}{Query} TraceId={TraceId}",
                context.Request.Method,
                context.Request.Path,
                sanitisedQuery,
                context.TraceIdentifier);
        }

        using var scope = _logger.BeginScope(new Dictionary<string, object>
        {
            ["TraceId"] = context.TraceIdentifier,
            ["RequestPath"] = context.Request.Path.Value ?? string.Empty
        });

        await _next(context);
    }

    private static string? SanitiseQueryString(string? queryString)
    {
        if (string.IsNullOrWhiteSpace(queryString))
            return null;

        var queryCollection = Microsoft.AspNetCore.WebUtilities.QueryHelpers.ParseQuery(queryString);
        var sanitised = queryCollection
            .Select(kv => $"{kv.Key}={( RedactedFields.Contains(kv.Key) ? "[REDACTED]" : kv.Value )}")
            .ToList();

        return sanitised.Count > 0 ? "?" + string.Join("&", sanitised) : null;
    }
}
