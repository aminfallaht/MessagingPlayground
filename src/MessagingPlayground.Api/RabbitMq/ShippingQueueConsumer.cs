using MessagingPlayground.Api.Contracts;
using Microsoft.Extensions.Options;

namespace MessagingPlayground.Api.RabbitMq;

/// <summary>
/// Shipping consumer, bound only to <c>order.placed</c>. Publishing an <c>order.cancelled</c>
/// event proves the exchange did the filtering: this queue never sees it.
/// </summary>
public sealed class ShippingQueueConsumer(
    ILogger<ShippingQueueConsumer> logger,
    RabbitMqConnection connection,
    IOptions<RabbitMqOptions> options)
    : RabbitMqQueueConsumer(logger, connection, options)
{
    /// <inheritdoc />
    protected override string QueueName => RabbitMqTopology.ShippingQueue;

    /// <inheritdoc />
    protected override Task HandleAsync(OrderPlaced order, string routingKey, CancellationToken cancellationToken)
    {
        logger.LogInformation(
            "Shipping prepared {RoutingKey} for order {OrderId} to customer {CustomerId}",
            routingKey,
            order.OrderId,
            order.CustomerId);

        return Task.CompletedTask;
    }
}
