using System.Reflection;
using FluentAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Domain.Entities;
using MortgageFraud.Infrastructure.Messaging;
using Xunit;

namespace MortgageFraud.UnitTests.Messaging;

/// <summary>
/// Unit tests for <see cref="OutboxRelayService"/>.
///
/// Because the batch processing logic is in the private <c>ProcessBatchAsync</c> method
/// (which is invoked by the <see cref="System.Threading.PeriodicTimer"/>), tests reach it
/// via reflection to avoid introducing a 5-second real timer delay.
/// </summary>
public sealed class OutboxRelayServiceTests
{
    private readonly Mock<IOutboxRepository> _outboxRepoMock = new();
    private readonly Mock<IEventPublisher>   _publisherMock  = new();
    private readonly Mock<IServiceScopeFactory> _scopeFactory = new();

    private readonly OutboxRelayService _sut;

    private static readonly MethodInfo ProcessBatchMethod =
        typeof(OutboxRelayService)
            .GetMethod("ProcessBatchAsync", BindingFlags.NonPublic | BindingFlags.Instance)
        ?? throw new InvalidOperationException(
            "ProcessBatchAsync method not found on OutboxRelayService. " +
            "Ensure the method name has not been renamed.");

    public OutboxRelayServiceTests()
    {
        // Use a real ServiceCollection to host the mocked services.
        // CreateAsyncScope() is an extension method; mock the underlying CreateScope() instead.
        var services = new ServiceCollection();
        services.AddSingleton(_outboxRepoMock.Object);
        services.AddSingleton(_publisherMock.Object);
        var provider = services.BuildServiceProvider();

        _scopeFactory
            .Setup(f => f.CreateScope())
            .Returns(() => provider.CreateScope());

        _sut = new OutboxRelayService(
            _scopeFactory.Object,
            NullLogger<OutboxRelayService>.Instance);
    }

    // ── 1. Empty batch → publisher not called ──────────────────────────

    [Fact]
    public async Task ProcessBatchAsync_EmptyBatch_PublisherNotCalled()
    {
        _outboxRepoMock
            .Setup(r => r.GetUnprocessedAsync(It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new List<OutboxMessage>());

        await InvokeProcessBatchAsync();

        _publisherMock.Verify(
            p => p.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    // ── 2. Successful message → published + MarkProcessed ─────────────

    [Fact]
    public async Task ProcessBatchAsync_SuccessfulMessage_PublishesAndMarksProcessed()
    {
        var message = OutboxMessage.Create("MortgageApplicationSubmitted", """{"id":"abc"}""");
        SetupMessages(message);

        await InvokeProcessBatchAsync();

        _publisherMock.Verify(
            p => p.PublishAsync("MortgageApplicationSubmitted", """{"id":"abc"}""", It.IsAny<CancellationToken>()),
            Times.Once);

        message.ProcessedAt.Should().NotBeNull();
        message.Error.Should().BeNull();
    }

    // ── 3. Multiple messages in a batch ───────────────────────────────

    [Fact]
    public async Task ProcessBatchAsync_MultipleMsgs_AllPublished()
    {
        var msg1 = OutboxMessage.Create("Event1", """{"n":1}""");
        var msg2 = OutboxMessage.Create("Event2", """{"n":2}""");
        var msg3 = OutboxMessage.Create("Event3", """{"n":3}""");

        SetupMessages(msg1, msg2, msg3);

        await InvokeProcessBatchAsync();

        _publisherMock.Verify(
            p => p.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Exactly(3));

        msg1.ProcessedAt.Should().NotBeNull();
        msg2.ProcessedAt.Should().NotBeNull();
        msg3.ProcessedAt.Should().NotBeNull();
    }

    // ── 4. Publish fails → message marked failed, next messages processed

    [Fact]
    public async Task ProcessBatchAsync_PublishFails_MessageMarkedFailedAndBatchContinues()
    {
        var failingMessage  = OutboxMessage.Create("FaultEvent",   """{"fail":true}""");
        var succeedingMessage = OutboxMessage.Create("GoodEvent",  """{"fail":false}""");

        SetupMessages(failingMessage, succeedingMessage);

        _publisherMock
            .Setup(p => p.PublishAsync("FaultEvent", It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new Exception("Service Bus unavailable"));

        _publisherMock
            .Setup(p => p.PublishAsync("GoodEvent", It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        await InvokeProcessBatchAsync();

        failingMessage.Error.Should().NotBeNullOrEmpty();
        failingMessage.ProcessedAt.Should().BeNull("failed messages are not marked processed");

        succeedingMessage.ProcessedAt.Should().NotBeNull("subsequent messages should still be processed");
    }

    // ── 5. Repository fetch fails → early return, no publish ──────────

    [Fact]
    public async Task ProcessBatchAsync_RepositoryFetchFails_NoPublishAttempted()
    {
        _outboxRepoMock
            .Setup(r => r.GetUnprocessedAsync(It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("DB connection lost"));

        await InvokeProcessBatchAsync();   // must not throw

        _publisherMock.Verify(
            p => p.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
            Times.Never);
    }

    // ── 6. SaveChanges fails → processing completes without rethrowing ─

    [Fact]
    public async Task ProcessBatchAsync_SaveChangesFails_DoesNotThrow()
    {
        SetupMessages(OutboxMessage.Create("Evt", "{}"));

        _outboxRepoMock
            .Setup(r => r.SaveChangesAsync(It.IsAny<CancellationToken>()))
            .ThrowsAsync(new Exception("DB write error"));

        var act = async () => await InvokeProcessBatchAsync();

        await act.Should().NotThrowAsync();
    }

    // ── 7. SaveChanges is called after processing ──────────────────────

    [Fact]
    public async Task ProcessBatchAsync_AfterProcessing_SaveChangesIsCalled()
    {
        SetupMessages(OutboxMessage.Create("Evt", "{}"));

        await InvokeProcessBatchAsync();

        _outboxRepoMock.Verify(
            r => r.SaveChangesAsync(It.IsAny<CancellationToken>()),
            Times.Once);
    }

    // ── 8. Empty batch → SaveChanges is NOT called (optimisation) ─────

    [Fact]
    public async Task ProcessBatchAsync_EmptyBatch_SaveChangesNotCalled()
    {
        _outboxRepoMock
            .Setup(r => r.GetUnprocessedAsync(It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new List<OutboxMessage>());

        await InvokeProcessBatchAsync();

        _outboxRepoMock.Verify(
            r => r.SaveChangesAsync(It.IsAny<CancellationToken>()),
            Times.Never);
    }

    // ── Helpers ──────────────────────────────────────────────────────

    private void SetupMessages(params OutboxMessage[] messages)
    {
        _outboxRepoMock
            .Setup(r => r.GetUnprocessedAsync(It.IsAny<int>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(messages.ToList());

        _outboxRepoMock
            .Setup(r => r.SaveChangesAsync(It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        _publisherMock
            .Setup(p => p.PublishAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
    }

    private Task InvokeProcessBatchAsync(CancellationToken ct = default)
    {
        var task = (Task)ProcessBatchMethod.Invoke(_sut, new object[] { ct })!;
        return task;
    }
}
