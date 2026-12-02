using MessagingPlayground.Api.Contracts;
using MessagingPlayground.Api.Infrastructure;
using MessagingPlayground.Api.Kafka;
using MessagingPlayground.Api.RabbitMq;
using Microsoft.AspNetCore.Http.HttpResults;

namespace MessagingPlayground.Api.Endpoints;

/// <summary>Publishes one event to both brokers so the results can be compared side by side.</summary>
public static class OrderEndpoints
{
    /// <summary>Maps the order endpoints.</summary>
    public static IEndpointRouteBuilder MapOrderEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/orders").WithTags("Orders");

        group.MapPost("/", PlaceOrderAsync)
            .WithName("PlaceOrder")
            .WithSummary("Publishes the same OrderPlaced event to RabbitMQ and Kafka")
            .WithDescription(
                "One request, two transports. The response reports where each broker put the message: " +
                "a routing key on an exchange for RabbitMQ, a partition and offset in a log for Kafka. " +
                "A broker that is down is reported per broker instead of failing the whole request.")
            .Produces<OrderResponse>(StatusCodes.Status202Accepted)
            .ProducesValidationProblem()
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        return app;
    }

    private static async Task<Results<Accepted<OrderResponse>, ValidationProblem>> PlaceOrderAsync(
        PlaceOrderRequest request,
        IRabbitMqPublisher rabbitMqPublisher,
        KafkaProducer kafkaProducer,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        var errors = OrderValidation.Validate(request);
        if (errors.Count > 0)
        {
            return TypedResults.ValidationProblem(errors);
        }

        var order = OrderPlaced.Create(request, timeProvider.GetUtcNow());

        var published = new List<PublishResult>(2)
        {
            await PublishSafelyAsync(() => rabbitMqPublisher.PublishAsync(order, RabbitMqTopology.OrderPlacedRoutingKey, cancellationToken)).ConfigureAwait(false),
            await PublishSafelyAsync(() => kafkaProducer.PublishAsync(order, cancellationToken)).ConfigureAwait(false),
        };

        return TypedResults.Accepted($"/api/orders/{order.OrderId}", new OrderResponse(order, published));
    }

    /// <summary>
    /// Keeps one broker's outage out of the other's way: the response still describes what happened,
    /// which is exactly the failure isolation the two brokers differ in.
    /// </summary>
    private static async Task<PublishResult> PublishSafelyAsync(Func<Task<PublishResult>> publish)
    {
        try
        {
            return await publish().ConfigureAwait(false);
        }
        catch (BrokerUnavailableException ex)
        {
            return new PublishResult(ex.Broker, Published: false, Detail: ex.Message);
        }
    }
}
