namespace MortgageFraud.Contracts.Responses;

public sealed class AuditTrailResponse
{
    public Guid ApplicationId { get; init; }
    public IReadOnlyList<AuditEntryDto> Entries { get; init; } = Array.Empty<AuditEntryDto>();
}

public sealed class AuditEntryDto
{
    public Guid Id { get; init; }
    public string EventType { get; init; } = default!;
    public string EventData { get; init; } = default!;
    public string Actor { get; init; } = default!;
    public DateTime OccurredAt { get; init; }
}
