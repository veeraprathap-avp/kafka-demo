using KafkaDemo.Domain.Events;

namespace KafkaDemo.Shared.Messaging;

/// <summary>
/// Abstraction over Kafka producer. Program against this interface,
/// not the Confluent SDK directly — makes testing and swapping brokers easy.
/// </summary>
public interface IEventPublisher
{
    /// <summary>
    /// Publishes a domain event to the appropriate topic.
    /// The topic is resolved by convention from event type.
    /// </summary>
    Task<PublishResult> PublishAsync<TEvent>(
        TEvent domainEvent,
        string? partitionKey = null,
        CancellationToken cancellationToken = default)
        where TEvent : DomainEvent;

    /// <summary>
    /// Publishes a batch of events in a single producer flush cycle.
    /// More efficient than multiple individual publishes for bulk operations.
    /// </summary>
    Task<IReadOnlyList<PublishResult>> PublishBatchAsync<TEvent>(
        IEnumerable<TEvent> domainEvents,
        Func<TEvent, string>? partitionKeySelector = null,
        CancellationToken cancellationToken = default)
        where TEvent : DomainEvent;
}

public sealed record PublishResult
{
    public bool IsSuccess { get; init; }
    public string? Topic { get; init; }
    public int? Partition { get; init; }
    public long? Offset { get; init; }
    public string? MessageId { get; init; }
    public string? ErrorMessage { get; init; }

    public static PublishResult Success(string topic, int partition, long offset, string messageId) =>
        new() { IsSuccess = true, Topic = topic, Partition = partition, Offset = offset, MessageId = messageId };

    public static PublishResult Failure(string errorMessage) =>
        new() { IsSuccess = false, ErrorMessage = errorMessage };
}

/// <summary>
/// Abstraction for Kafka consumers.
/// Implement this interface per event type for clean separation of concerns.
/// </summary>
public interface IEventHandler<TEvent> where TEvent : DomainEvent
{
    Task HandleAsync(TEvent domainEvent, MessageContext context, CancellationToken cancellationToken);
}

/// <summary>
/// Context passed to event handlers — contains Kafka metadata useful
/// for logging, tracing, and DLQ handling.
/// </summary>
public sealed class MessageContext
{
    public required string Topic { get; init; }
    public required int Partition { get; init; }
    public required long Offset { get; init; }
    public required string CorrelationId { get; init; }
    public required DateTimeOffset Timestamp { get; init; }
    public int RetryCount { get; init; }
}
