using Confluent.Kafka;
using KafkaDemo.Shared.Configuration;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

/// <summary>
/// Checks Kafka broker reachability as part of the health check endpoint.
/// Kubernetes liveness/readiness probes can hit /health to verify Kafka connectivity.
/// </summary>
public sealed class KafkaHealthCheck : IHealthCheck
{
    private readonly KafkaSettings _settings;

    public KafkaHealthCheck(IOptions<KafkaSettings> settings)
    {
        _settings = settings.Value;
    }

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        try
        {
            using var adminClient = new AdminClientBuilder(
                new AdminClientConfig { BootstrapServers = _settings.BootstrapServers })
                .Build();

            await Task.Run(() =>
            {
                var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(5));
                return metadata.Brokers.Count > 0;
            }, cancellationToken);

            return HealthCheckResult.Healthy("Kafka brokers reachable");
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy("Kafka unreachable", ex);
        }
    }
}
