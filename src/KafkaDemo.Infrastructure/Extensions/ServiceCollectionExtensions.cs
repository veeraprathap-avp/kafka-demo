using KafkaDemo.Infrastructure.Kafka;
using KafkaDemo.Shared.Configuration;
using KafkaDemo.Shared.Messaging;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace KafkaDemo.Infrastructure.Extensions;

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the Kafka infrastructure: settings, publisher, and optionally the consumer host.
    /// Call this from both the Publisher and Consumer service Program.cs.
    /// </summary>
    public static IServiceCollection AddKafkaInfrastructure(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        // Bind and validate settings at startup — fails fast if config is missing
        services.AddOptions<KafkaSettings>()
            .Bind(configuration.GetSection(KafkaSettings.SectionName))
            .ValidateDataAnnotations()
            // Ensure a consumer group id is provided at runtime — required for consumers to join a group
            .Validate(k => !string.IsNullOrWhiteSpace(k.Consumer?.GroupId), "Kafka:Consumer:GroupId must be set and non-empty")
            .ValidateOnStart();

        // Producer is a singleton: one producer instance per process is the Confluent recommendation
        services.AddSingleton<IEventPublisher, KafkaEventPublisher>();

        return services;
    }
}
