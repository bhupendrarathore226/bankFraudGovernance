using Azure.Messaging.ServiceBus;
using MortgageFraud.Application.Abstractions;
using Microsoft.Extensions.Logging;

namespace MortgageFraud.Infrastructure.Messaging;

/// <summary>
/// Publishes integration events to Azure Service Bus using Azure Managed Identity.
/// This publisher is invoked only by the OutboxRelayService — NOT directly by command handlers.
/// </summary>
public sealed class ServiceBusEventPublisher : IEventPublisher, IAsyncDisposable
{
    private readonly ServiceBusSender _sender;
    private readonly ILogger<ServiceBusEventPublisher> _logger;

    public ServiceBusEventPublisher(ServiceBusSender sender, ILogger<ServiceBusEventPublisher> logger)
    {
        _sender = sender;
        _logger = logger;
    }

    public async Task PublishAsync(string eventType, string payload, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(eventType);
        ArgumentException.ThrowIfNullOrWhiteSpace(payload);

        var message = new ServiceBusMessage(payload)
        {
            ContentType = "application/json",
            Subject = eventType,
            MessageId = Guid.NewGuid().ToString()
        };
        message.ApplicationProperties["EventType"] = eventType;

        await _sender.SendMessageAsync(message, cancellationToken);

        _logger.LogInformation("Published event {EventType} MessageId={MessageId}.",
            eventType, message.MessageId);
    }

    public async ValueTask DisposeAsync() => await _sender.DisposeAsync();
}
