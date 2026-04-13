using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Domain.DomainEvents;

public sealed record FraudDetectedEvent(
    Guid ApplicationId,
    string ApplicantId,
    RiskBand RiskBand) : IDomainEvent
{
    public Guid EventId { get; } = Guid.NewGuid();
    public DateTime OccurredAt { get; } = DateTime.UtcNow;
}
