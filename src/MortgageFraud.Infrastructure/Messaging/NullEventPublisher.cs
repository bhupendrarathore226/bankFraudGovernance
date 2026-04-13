using MortgageFraud.Application.Abstractions;

namespace MortgageFraud.Infrastructure.Messaging;

/// <summary>
/// No-op <see cref="IEventPublisher"/> registered when the Service Bus namespace is not
/// configured (e.g. local development without Azure access).  All publish calls are silently
/// discarded.  OutboxRelayService will still mark messages as processed so they do not
/// accumulate in the outbox table.
/// </summary>
internal sealed class NullEventPublisher : IEventPublisher
{
    public Task PublishAsync(string eventType, string payload, CancellationToken cancellationToken = default)
        => Task.CompletedTask;
}
