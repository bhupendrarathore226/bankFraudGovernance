namespace MortgageFraud.Domain.Entities;

/// <summary>
/// Immutable audit log entry for a mortgage application lifecycle event.
/// Never updated after creation.
/// </summary>
public sealed class AuditTrailEntry
{
    public Guid Id { get; private set; }
    public Guid ApplicationId { get; private set; }
    public string EventType { get; private set; } = default!;

    /// <summary>JSON-serialised event detail. Must not contain raw PII.</summary>
    public string EventData { get; private set; } = default!;
    public string Actor { get; private set; } = default!;
    public DateTime OccurredAt { get; private set; }

    // Required by EF Core
    private AuditTrailEntry() { }

    public static AuditTrailEntry Create(
        Guid applicationId,
        string eventType,
        string eventData,
        string actor)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(eventType);
        ArgumentException.ThrowIfNullOrWhiteSpace(eventData);
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);

        return new AuditTrailEntry
        {
            Id = Guid.NewGuid(),
            ApplicationId = applicationId,
            EventType = eventType,
            EventData = eventData,
            Actor = actor,
            OccurredAt = DateTime.UtcNow
        };
    }
}
