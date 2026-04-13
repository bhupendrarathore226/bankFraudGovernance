namespace MortgageFraud.Domain.DomainEvents;

public sealed record MortgageApplicationSubmittedEvent(
    Guid ApplicationId,
    string ApplicantId,
    string SsnHash) : IDomainEvent
{
    public Guid EventId { get; } = Guid.NewGuid();
    public DateTime OccurredAt { get; } = DateTime.UtcNow;
}
