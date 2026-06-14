using System.Text.Json.Serialization;

namespace KafkaDemo.Shared.Messaging;

/// <summary>
/// Wraps every Kafka message with envelope metadata. This is the
/// "message envelope pattern" — the actual event payload lives in Data,
/// while routing/tracing metadata sits in headers and envelope fields.
///
/// This allows consumers to route, filter, and trace messages without
/// deserializing the payload, and enables schema evolution.
/// </summary>
public sealed class MessageEnvelope<T>
{
    [JsonPropertyName("messageId")]
    public string MessageId { get; init; } = Guid.NewGuid().ToString();

    [JsonPropertyName("correlationId")]
    public required string CorrelationId { get; init; }

    [JsonPropertyName("eventType")]
    public required string EventType { get; init; }

    [JsonPropertyName("schemaVersion")]
    public int SchemaVersion { get; init; } = 1;

    [JsonPropertyName("source")]
    public required string Source { get; init; }

    [JsonPropertyName("timestamp")]
    public DateTimeOffset Timestamp { get; init; } = DateTimeOffset.UtcNow;

    [JsonPropertyName("data")]
    public required T Data { get; init; }
}

/// <summary>
/// Standard Kafka message headers used across all messages.
/// Using constants avoids typos and makes it easy to search for header usages.
/// </summary>
public static class KafkaHeaders
{
    public const string CorrelationId = "X-Correlation-Id";
    public const string EventType = "X-Event-Type";
    public const string SchemaVersion = "X-Schema-Version";
    public const string Source = "X-Source";
    public const string RetryCount = "X-Retry-Count";
    public const string OriginalTopic = "X-Original-Topic";
    public const string FailureReason = "X-Failure-Reason";
    public const string Timestamp = "X-Timestamp";
}
