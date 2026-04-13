using System.Net;
using System.Text.Json;
using MortgageFraud.Application.Exceptions;
using MortgageFraud.Contracts.Responses;

namespace MortgageFraud.API.Middleware;

/// <summary>
/// Global exception handling middleware. Converts domain/application exceptions
/// to standardised RFC-7807 Problem Details-style JSON responses.
/// No raw exception messages are leaked to clients in production.
/// </summary>
public sealed class ExceptionHandlingMiddleware
{
    private readonly RequestDelegate _next;
    private readonly ILogger<ExceptionHandlingMiddleware> _logger;
    private readonly IHostEnvironment _env;

    public ExceptionHandlingMiddleware(
        RequestDelegate next,
        ILogger<ExceptionHandlingMiddleware> logger,
        IHostEnvironment env)
    {
        _next = next;
        _logger = logger;
        _env = env;
    }

    public async Task InvokeAsync(HttpContext context)
    {
        try
        {
            await _next(context);
        }
        catch (Exception ex)
        {
            await HandleExceptionAsync(context, ex);
        }
    }

    private async Task HandleExceptionAsync(HttpContext context, Exception exception)
    {
        var traceId = context.TraceIdentifier;

        var (statusCode, title, detail, validationErrors) = exception switch
        {
            ApplicationValidationException ve => (
                (int)HttpStatusCode.UnprocessableEntity,
                "Validation failed.",
                "One or more validation errors occurred.",
                ve.Errors),

            ArgumentException ae => (
                (int)HttpStatusCode.BadRequest,
                "Invalid argument.",
                _env.IsDevelopment() ? ae.Message : "The request contained invalid data.",
                (IDictionary<string, string[]>?)null),

            KeyNotFoundException => (
                (int)HttpStatusCode.NotFound,
                "Resource not found.",
                "The requested resource does not exist.",
                (IDictionary<string, string[]>?)null),

            _ => (
                (int)HttpStatusCode.InternalServerError,
                "An unexpected error occurred.",
                _env.IsDevelopment() ? exception.Message : "Please try again later or contact support.",
                (IDictionary<string, string[]>?)null)
        };

        if (statusCode >= 500)
        {
            _logger.LogError(exception, "Unhandled exception. TraceId={TraceId}", traceId);
        }
        else
        {
            _logger.LogWarning(exception, "Handled exception {ExceptionType}. TraceId={TraceId}",
                exception.GetType().Name, traceId);
        }

        var response = new ApiErrorResponse
        {
            TraceId = traceId,
            StatusCode = statusCode,
            Title = title,
            Detail = detail,
            ValidationErrors = validationErrors
        };

        context.Response.StatusCode = statusCode;
        context.Response.ContentType = "application/problem+json";

        await context.Response.WriteAsync(
            JsonSerializer.Serialize(response, new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase }));
    }
}
