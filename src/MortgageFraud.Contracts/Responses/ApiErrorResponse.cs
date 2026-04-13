namespace MortgageFraud.Contracts.Responses;

public sealed class ApiErrorResponse
{
    public string TraceId { get; init; } = default!;
    public int StatusCode { get; init; }
    public string Title { get; init; } = default!;
    public string? Detail { get; init; }
    public IDictionary<string, string[]>? ValidationErrors { get; init; }
    public DateTime Timestamp { get; init; } = DateTime.UtcNow;
}
