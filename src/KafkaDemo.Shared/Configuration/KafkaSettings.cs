namespace KafkaDemo.Shared.Configuration;

/// <summary>
/// Strongly-typed Kafka configuration. Bind from appsettings.json under "Kafka".
/// All production-relevant options are surfaced here so nothing is hardcoded.
/// </summary>
public sealed class KafkaSettings
{
    public const string SectionName = "Kafka";

    /// <summary>Comma-separated list of broker addresses, e.g. "broker1:9092,broker2:9092"</summary>
    public required string BootstrapServers { get; init; }

    public ProducerSettings Producer { get; init; } = new();
    // Do not create a ConsumerSettings instance here because ConsumerSettings has a
    // required GroupId property. Configuration binding will populate this at runtime.
    public ConsumerSettings Consumer { get; init; } = null!;
    public SchemaSettings Schema { get; init; } = new();
    public TopicsSettings Topics { get; init; } = new();
}

public sealed class ProducerSettings
{
    /// <summary>
    /// 0 = fire-and-forget, 1 = leader ack, -1/all = full ISR ack.
    /// Use "all" for financial/critical events in production.
    /// </summary>
    public string Acks { get; init; } = "all";

    /// <summary>Retry attempts on transient failures. Combine with idempotence.</summary>
    public int MessageSendMaxRetries { get; init; } = 3;

    /// <summary>Enables exactly-once producer semantics — prevents duplicates on retry.</summary>
    public bool EnableIdempotence { get; init; } = true;

    /// <summary>Max time (ms) to wait before sending a batch.</summary>
    public int LingerMs { get; init; } = 5;

    /// <summary>Local buffer max size in bytes before blocking.</summary>
    public int QueueBufferingMaxMessages { get; init; } = 100_000;

    /// <summary>Compression for large-volume topics. "snappy" is a good default.</summary>
    public string CompressionType { get; init; } = "snappy";

    /// <summary>Max delivery report timeout in seconds.</summary>
    public int RequestTimeoutMs { get; init; } = 30_000;
}

public sealed class ConsumerSettings
{
    public required string GroupId { get; init; }

    /// <summary>
    /// "earliest" = process from beginning (useful for replay).
    /// "latest" = only new messages (standard for live consumers).
    /// </summary>
    public string AutoOffsetReset { get; init; } = "earliest";

    /// <summary>
    /// Set to false for manual offset commit — gives you at-least-once processing
    /// with control over when an offset is committed (after successful processing).
    /// </summary>
    public bool EnableAutoCommit { get; init; } = false;

    /// <summary>Max poll interval before the broker considers the consumer dead.</summary>
    public int MaxPollIntervalMs { get; init; } = 300_000;

    /// <summary>Session timeout: how long until broker considers consumer failed.</summary>
    public int SessionTimeoutMs { get; init; } = 45_000;

    /// <summary>Max messages fetched per partition per poll.</summary>
    public int MaxPartitionFetchBytes { get; init; } = 1_048_576;
}

public sealed class SchemaSettings
{
    public string? RegistryUrl { get; init; }
}

public sealed class TopicsSettings
{
    public string OrderEvents { get; init; } = "order-events";
    public string OrderNotifications { get; init; } = "order-notifications";
    public string DeadLetterQueue { get; init; } = "order-events.dlq";
}
