using MortgageFraud.Application.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MortgageFraud.Infrastructure.Messaging;

/// <summary>
/// Background relay service that polls the outbox table every 5 seconds and publishes
/// unprocessed messages to Azure Service Bus.
/// 
/// Failure handling:
///   - On publish error: log the exception, mark the message with the error, then skip.
///   - Do NOT retry inline — next poll cycle will attempt redelivery.
/// This ensures a message that causes transient failures is not indefinitely retried within
/// the same process cycle, preventing Service Bus throttling or message storms.
/// </summary>
public sealed class OutboxRelayService : BackgroundService
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromSeconds(5);
    private const int BatchSize = 20;

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<OutboxRelayService> _logger;

    public OutboxRelayService(IServiceScopeFactory scopeFactory, ILogger<OutboxRelayService> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("OutboxRelayService started. PollInterval={Interval}s BatchSize={Batch}",
            PollInterval.TotalSeconds, BatchSize);

        using var timer = new PeriodicTimer(PollInterval);

        while (!stoppingToken.IsCancellationRequested && await timer.WaitForNextTickAsync(stoppingToken))
        {
            await ProcessBatchAsync(stoppingToken);
        }

        _logger.LogInformation("OutboxRelayService stopped.");
    }

    private async Task ProcessBatchAsync(CancellationToken stoppingToken)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();

        var outboxRepo = scope.ServiceProvider.GetRequiredService<IOutboxRepository>();
        var publisher = scope.ServiceProvider.GetRequiredService<IEventPublisher>();

        List<Domain.Entities.OutboxMessage> messages;
        try
        {
            messages = (await outboxRepo.GetUnprocessedAsync(BatchSize, stoppingToken)).ToList();
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "OutboxRelayService failed to fetch unprocessed messages.");
            return;
        }

        if (messages.Count == 0)
            return;

        _logger.LogDebug("OutboxRelayService processing batch of {Count} message(s).", messages.Count);

        foreach (var message in messages)
        {
            try
            {
                await publisher.PublishAsync(message.EventType, message.Payload, stoppingToken);
                message.MarkProcessed();
            }
            catch (Exception ex)
            {
                // Log + skip; next poll will retry
                var truncatedError = ex.Message[..Math.Min(ex.Message.Length, 500)];
                _logger.LogWarning(ex, "Failed to publish outbox message {Id} (EventType={EventType}). Will retry next cycle.",
                    message.Id, message.EventType);
                message.MarkFailed(truncatedError);
            }
        }

        try
        {
            await outboxRepo.SaveChangesAsync(stoppingToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "OutboxRelayService failed to persist processed/failed state.");
        }
    }
}
