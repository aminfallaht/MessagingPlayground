using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace MessagingPlayground.Api.RabbitMq;

/// <summary>Readiness check: the API can serve reads, but publishing needs a live broker.</summary>
public sealed class RabbitMqHealthCheck(RabbitMqConnection connection, IOptions<RabbitMqOptions> options) : IHealthCheck
{
    /// <inheritdoc />
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken)
    {
        var settings = options.Value;

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));

        try
        {
            var amqpConnection = await connection.GetAsync(timeout.Token).ConfigureAwait(false);
            return amqpConnection.IsOpen
                ? HealthCheckResult.Healthy($"Connected to {settings.HostName}:{settings.Port}{settings.VirtualHost}.")
                : HealthCheckResult.Unhealthy($"The connection to {settings.HostName}:{settings.Port} is closed.");
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy($"Cannot reach {settings.HostName}:{settings.Port}.", ex);
        }
    }
}
