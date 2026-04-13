namespace MortgageFraud.Domain.DomainEvents;

public interface IDomainEvent
{
    Guid EventId { get; }
    DateTime OccurredAt { get; }
}
