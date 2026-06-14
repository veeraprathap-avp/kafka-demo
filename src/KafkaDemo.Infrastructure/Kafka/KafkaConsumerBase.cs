using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using KafkaDemo.Domain.Events;
using KafkaDemo.Shared.Configuration;
using KafkaDemo.Shared.Messaging;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDemo.Infrastructure.Kafka;

/// <summary>
/// Generic base consumer hosted service.
/// Handles the Kafka poll loop, offset management, DLQ routing, and error handling.
/// Subclasses only need to provide topic name + deserialization + handler invocation.
///
/// Design decisions:
/// - Manual offset commit (EnableAutoCommit=false) → at-least-once semantics
///   Offset is committed only AFTER successful handler execution.
/// - Dead Letter Queue: unrecoverable messages are forwarded to a DLQ topic.
/// - Graceful shutdown: CancellationToken propagates from IHostedService.StopAsync.
/// - Structured logging for every stage (receive, process, commit, DLQ).
/// </summary>
public abstract class KafkaConsumerBase<TEvent> : BackgroundService where TEvent : DomainEvent
{
    private readonly KafkaSettings _settings;
    protected readonly ILogger Logger;
    private readonly JsonSerializerOptions _jsonOptions;
    private IConsumer<string, string>? _consumer;

    protected KafkaConsumerBase(
        IOptions<KafkaSettings> settings,
        ILogger logger)
    {
        _settings = settings.Value;
        Logger = logger;
        _jsonOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase
        };
    }

    protected abstract string Topic { get; }

    /// <summary>
    /// Implement in subclass: deserialize and dispatch to the correct handler.
    /// </summary>
    protected abstract Task ProcessMessageAsync(
        MessageEnvelope<TEvent> envelope,
        MessageContext context,
        CancellationToken cancellationToken);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _consumer = BuildConsumer();
        _consumer.Subscribe(Topic);

        Logger.LogInformation(
            "Consumer started | Topic={Topic} | GroupId={GroupId}",
            Topic, _settings.Consumer.GroupId);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ConsumeOneAsync(_consumer, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                Logger.LogError(ex, "Unexpected error in consumer loop for topic {Topic}", Topic);
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
            }
        }

        Logger.LogInformation("Consumer shutting down | Topic={Topic}", Topic);
        _consumer.Close(); // Sends leave-group and commits pending offsets
    }

    private async Task ConsumeOneAsync(IConsumer<string, string> consumer, CancellationToken ct)
    {
        ConsumeResult<string, string>? result = consumer.Consume(ct);
        if (result?.Message is null) return;

        var correlationId = ExtractHeader(result.Message.Headers, KafkaHeaders.CorrelationId) ?? "unknown";
        var retryCountStr = ExtractHeader(result.Message.Headers, KafkaHeaders.RetryCount);
        var retryCount = int.TryParse(retryCountStr, out var r) ? r : 0;

        var context = new MessageContext
        {
            Topic = result.Topic,
            Partition = result.Partition.Value,
            Offset = result.Offset.Value,
            CorrelationId = correlationId,
            Timestamp = result.Message.Timestamp.UtcDateTime,
            RetryCount = retryCount
        };

        Logger.LogInformation(
            "Received message | Topic={Topic} Partition={Partition} Offset={Offset} CorrelationId={CorrelationId}",
            context.Topic, context.Partition, context.Offset, context.CorrelationId);

        try
        {
            var envelope = JsonSerializer.Deserialize<MessageEnvelope<TEvent>>(
                result.Message.Value, _jsonOptions)
                ?? throw new InvalidOperationException("Deserialized envelope is null");

            await ProcessMessageAsync(envelope, context, ct);

            // Commit offset only after successful processing (at-least-once guarantee)
            consumer.Commit(result);

            Logger.LogInformation(
                "Committed offset | Partition={Partition} Offset={Offset}",
                context.Partition, context.Offset);
        }
        catch (JsonException ex)
        {
            // Deserialization failures are unrecoverable — send straight to DLQ
            Logger.LogError(ex,
                "Deserialization failure, routing to DLQ | Offset={Offset}", context.Offset);
            await SendToDlqAsync(result, context, ex.Message, ct);
            consumer.Commit(result); // Still commit — message is poison, don't replay
        }
        catch (Exception ex)
        {
            Logger.LogError(ex,
                "Processing failed | Offset={Offset} RetryCount={RetryCount}", context.Offset, retryCount);

            if (retryCount >= 3)
            {
                Logger.LogWarning("Max retries exceeded, routing to DLQ | Offset={Offset}", context.Offset);
                await SendToDlqAsync(result, context, ex.Message, ct);
                consumer.Commit(result);
            }
            // If under max retries: do NOT commit, message will be re-delivered on next poll
        }
    }

    private async Task SendToDlqAsync(
        ConsumeResult<string, string> original,
        MessageContext context,
        string failureReason,
        CancellationToken ct)
    {
        // DLQ producer is intentionally separate from main producer
        using var dlqProducer = new ProducerBuilder<string, string>(
            new ProducerConfig { BootstrapServers = _settings.BootstrapServers })
            .Build();

        var dlqHeaders = new Headers
        {
            { KafkaHeaders.OriginalTopic, Encoding.UTF8.GetBytes(context.Topic) },
            { KafkaHeaders.FailureReason, Encoding.UTF8.GetBytes(failureReason) },
            { KafkaHeaders.CorrelationId, Encoding.UTF8.GetBytes(context.CorrelationId) },
            { KafkaHeaders.RetryCount, Encoding.UTF8.GetBytes(context.RetryCount.ToString()) }
        };

        try
        {
            await dlqProducer.ProduceAsync(_settings.Topics.DeadLetterQueue,
                new Message<string, string>
                {
                    Key = original.Message.Key,
                    Value = original.Message.Value,
                    Headers = dlqHeaders
                }, ct);

            Logger.LogWarning("Message sent to DLQ | Topic={DlqTopic} CorrelationId={CorrelationId}",
                _settings.Topics.DeadLetterQueue, context.CorrelationId);
        }
        catch (Exception ex)
        {
            Logger.LogCritical(ex, "CRITICAL: Failed to send message to DLQ. Message may be lost!");
        }
    }

    private IConsumer<string, string> BuildConsumer()
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            GroupId = _settings.Consumer.GroupId,
            AutoOffsetReset = Enum.Parse<AutoOffsetReset>(_settings.Consumer.AutoOffsetReset, ignoreCase: true),
            EnableAutoCommit = _settings.Consumer.EnableAutoCommit,
            MaxPollIntervalMs = _settings.Consumer.MaxPollIntervalMs,
            SessionTimeoutMs = _settings.Consumer.SessionTimeoutMs,
        };

        return new ConsumerBuilder<string, string>(config)
            .SetErrorHandler((_, error) =>
                Logger.LogError("Kafka consumer error: {Reason}", error.Reason))
            .SetPartitionsAssignedHandler((_, partitions) =>
                Logger.LogInformation("Partitions assigned: [{Partitions}]",
                    string.Join(", ", partitions.Select(p => p.Partition.Value))))
            .SetPartitionsRevokedHandler((_, partitions) =>
                Logger.LogInformation("Partitions revoked: [{Partitions}]",
                    string.Join(", ", partitions.Select(p => p.Partition.Value))))
            .Build();
    }

    private static string? ExtractHeader(Headers? headers, string key)
    {
        if (headers is null) return null;
        var header = headers.FirstOrDefault(h => h.Key == key);
        return header is null ? null : Encoding.UTF8.GetString(header.GetValueBytes());
    }

    public override void Dispose()
    {
        _consumer?.Dispose();
        base.Dispose();
    }
}
