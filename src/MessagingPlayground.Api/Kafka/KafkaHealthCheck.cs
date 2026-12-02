using Confluent.Kafka;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace MessagingPlayground.Api.Kafka;

/// <summary>Readiness check: asks the cluster for its metadata with a short timeout.</summary>
public sealed class KafkaHealthCheck(IOptions<KafkaOptions> options) : IHealthCheck
{
    /// <inheritdoc />
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken)
    {
        var settings = options.Value;

        try
        {
            using var admin = new AdminClientBuilder(new AdminClientConfig
            {
                BootstrapServers = settings.BootstrapServers,
                ClientId = "messaging-playground/health",
                SocketTimeoutMs = 3000,
            }).Build();

            var metadata = admin.GetMetadata(TimeSpan.FromSeconds(3));

            return Task.FromResult(metadata.Brokers.Count > 0
                ? HealthCheckResult.Healthy($"Connected to {metadata.Brokers.Count} broker(s) in cluster {metadata.OriginatingBrokerId}.")
                : HealthCheckResult.Unhealthy($"No broker answered at {settings.BootstrapServers}."));
        }
        catch (Exception ex)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy($"Cannot reach {settings.BootstrapServers}.", ex));
        }
    }
}
