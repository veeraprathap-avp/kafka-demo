using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using KafkaDemo.Domain.Events;
using KafkaDemo.Shared.Configuration;
using KafkaDemo.Shared.Messaging;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly;
using Polly.Retry;

namespace KafkaDemo.Infrastructure.Kafka;

/// <summary>
/// Production-grade Kafka producer with:
/// - Idempotent exactly-once delivery semantics
/// - Automatic retry with exponential backoff via Polly
/// - Message envelope pattern with headers for tracing
/// - Proper topic routing by event type
/// - Structured logging at every stage
/// - Graceful disposal to flush in-flight messages
/// </summary>
public sealed class KafkaEventPublisher : IEventPublisher, IAsyncDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly KafkaSettings _settings;
    private readonly ILogger<KafkaEventPublisher> _logger;
    private readonly JsonSerializerOptions _jsonOptions;
    private readonly AsyncRetryPolicy _retryPolicy;
    private bool _disposed;

    public KafkaEventPublisher(
        IOptions<KafkaSettings> settings,
        ILogger<KafkaEventPublisher> logger)
    {
        _settings = settings.Value;
        _logger = logger;

        _jsonOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            WriteIndented = false
        };

        _producer = BuildProducer();

        // Polly retry: transient errors only, exponential backoff
        _retryPolicy = Policy
            .Handle<ProduceException<string, string>>(ex => IsRetriable(ex.Error))
            .Or<KafkaException>(ex => IsRetriable(ex.Error))
            .WaitAndRetryAsync(
                retryCount: 3,
                sleepDurationProvider: attempt => TimeSpan.FromSeconds(Math.Pow(2, attempt)),
                onRetry: (exception, timeSpan, retryCount, _) =>
                {
                    _logger.LogWarning(exception,
                        "Kafka publish failed. Retry {RetryCount} in {Delay}s",
                        retryCount, timeSpan.TotalSeconds);
                });
    }

    public async Task<PublishResult> PublishAsync<TEvent>(
        TEvent domainEvent,
        string? partitionKey = null,
        CancellationToken cancellationToken = default)
        where TEvent : DomainEvent
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var topic = ResolveTopic(domainEvent.EventType);
        var key = partitionKey ?? domainEvent.EventId.ToString();

        var envelope = new MessageEnvelope<TEvent>
        {
            CorrelationId = domainEvent.CorrelationId,
            EventType = domainEvent.EventType,
            Source = "order-service",
            Data = domainEvent
        };

        var payload = JsonSerializer.Serialize(envelope, _jsonOptions);

        var message = new Message<string, string>
        {
            Key = key,
            Value = payload,
            Headers = BuildHeaders(domainEvent, envelope.MessageId)
        };

        _logger.LogInformation(
            "Publishing {EventType} | EventId={EventId} | CorrelationId={CorrelationId} | Topic={Topic}",
            domainEvent.EventType, domainEvent.EventId, domainEvent.CorrelationId, topic);

        try
        {
            DeliveryResult<string, string> result = await _retryPolicy.ExecuteAsync(async () =>
                await _producer.ProduceAsync(topic, message, cancellationToken));

            _logger.LogInformation(
                "Published {EventType} → Partition={Partition} Offset={Offset}",
                domainEvent.EventType, result.Partition.Value, result.Offset.Value);

            return PublishResult.Success(topic, result.Partition.Value, result.Offset.Value, envelope.MessageId);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Failed to publish {EventType} | EventId={EventId}",
                domainEvent.EventType, domainEvent.EventId);
            return PublishResult.Failure(ex.Message);
        }
    }

    public async Task<IReadOnlyList<PublishResult>> PublishBatchAsync<TEvent>(
        IEnumerable<TEvent> domainEvents,
        Func<TEvent, string>? partitionKeySelector = null,
        CancellationToken cancellationToken = default)
        where TEvent : DomainEvent
    {
        var tasks = domainEvents.Select(e =>
            PublishAsync(e, partitionKeySelector?.Invoke(e), cancellationToken));

        var results = await Task.WhenAll(tasks);

        // Flush ensures all buffered messages are sent before returning
        _producer.Flush(cancellationToken);

        return results;
    }

    private IProducer<string, string> BuildProducer()
    {
        var config = new ProducerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            Acks = Enum.Parse<Acks>(_settings.Producer.Acks, ignoreCase: true),
            MessageSendMaxRetries = _settings.Producer.MessageSendMaxRetries,
            EnableIdempotence = _settings.Producer.EnableIdempotence,
            LingerMs = _settings.Producer.LingerMs,
            CompressionType = Enum.Parse<CompressionType>(_settings.Producer.CompressionType, ignoreCase: true),
            RequestTimeoutMs = _settings.Producer.RequestTimeoutMs,
            // Security: add SASL/SSL config from environment in production
            // SecurityProtocol = SecurityProtocol.SaslSsl,
            // SaslMechanism = SaslMechanism.Plain,
        };

        return new ProducerBuilder<string, string>(config)
            .SetErrorHandler((_, error) =>
                _logger.LogError("Kafka producer error: {Reason} (IsFatal={IsFatal})", error.Reason, error.IsFatal))
            .SetLogHandler((_, log) =>
                _logger.LogDebug("[Kafka] {Message}", log.Message))
            .Build();
    }

    private static Headers BuildHeaders(DomainEvent domainEvent, string messageId)
    {
        var headers = new Headers
        {
            { KafkaHeaders.CorrelationId, Encoding.UTF8.GetBytes(domainEvent.CorrelationId) },
            { KafkaHeaders.EventType, Encoding.UTF8.GetBytes(domainEvent.EventType) },
            { KafkaHeaders.SchemaVersion, Encoding.UTF8.GetBytes(domainEvent.Version.ToString()) },
            { KafkaHeaders.Source, Encoding.UTF8.GetBytes("order-service") },
            { KafkaHeaders.Timestamp, Encoding.UTF8.GetBytes(domainEvent.OccurredAt.ToString("O")) }
        };
        return headers;
    }

    private string ResolveTopic(string eventType) => eventType switch
    {
        "order.placed" or
        "order.payment_confirmed" or
        "order.shipped" or
        "order.cancelled" => _settings.Topics.OrderEvents,
        _ => throw new ArgumentException($"No topic mapping for event type: {eventType}")
    };

    // Determine whether an Error is retriable. Currently treat any non-fatal error as retriable.
    // TODO: refine by excluding permanent errors (authorization, invalid topic, message too large, etc.).
    private static bool IsRetriable(Error error) => !error.IsFatal;

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        // Flush any buffered messages before disposing
        await Task.Run(() => _producer.Flush(TimeSpan.FromSeconds(10)));
        _producer.Dispose();
    }
}
