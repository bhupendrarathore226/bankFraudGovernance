using MortgageFraud.Application.Abstractions;

namespace MortgageFraud.IntegrationTests.Infrastructure.Stubs;

/// <summary>
/// Discards all published events.
/// Ensures integration tests run without a real Azure Service Bus connection.
/// </summary>
internal sealed class NullEventPublisher : IEventPublisher
{
    public Task PublishAsync(string eventType, string payload, CancellationToken cancellationToken = default)
        => Task.CompletedTask;
}
