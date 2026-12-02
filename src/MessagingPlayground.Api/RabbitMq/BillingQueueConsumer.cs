using MessagingPlayground.Api.Contracts;
using Microsoft.Extensions.Options;

namespace MessagingPlayground.Api.RabbitMq;

/// <summary>
/// Billing consumer, bound with the wildcard <c>order.*</c>, so it sees every order event -
/// including <c>order.cancelled</c>, which the shipping consumer never receives.
/// </summary>
public sealed class BillingQueueConsumer(
    ILogger<BillingQueueConsumer> logger,
    RabbitMqConnection connection,
    IOptions<RabbitMqOptions> options)
    : RabbitMqQueueConsumer(logger, connection, options)
{
    /// <inheritdoc />
    protected override string QueueName => RabbitMqTopology.BillingQueue;

    /// <inheritdoc />
    protected override Task HandleAsync(OrderPlaced order, string routingKey, CancellationToken cancellationToken)
    {
        logger.LogInformation(
            "Billing handled {RoutingKey} for order {OrderId}: {Amount} {Currency}",
            routingKey,
            order.OrderId,
            order.Amount,
            order.Currency);

        return Task.CompletedTask;
    }
}
