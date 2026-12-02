using MessagingPlayground.Api.Contracts;
using MessagingPlayground.Api.RabbitMq;
using Microsoft.AspNetCore.Http.HttpResults;

namespace MessagingPlayground.Api.Endpoints;

/// <summary>Endpoints that exercise RabbitMQ's routing and push-based consumption.</summary>
public static class RabbitMqEndpoints
{
    /// <summary>Maps the RabbitMQ endpoints.</summary>
    public static IEndpointRouteBuilder MapRabbitMqEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/rabbitmq").WithTags("RabbitMQ");

        group.MapPost("/orders", PublishAsync)
            .WithName("PublishToRabbitMq")
            .WithSummary("Publishes an order event to the RabbitMQ topic exchange")
            .WithDescription(
                "The routing key decides who receives it: order.placed reaches the billing and shipping queues, " +
                "order.cancelled reaches only billing because shipping is bound to order.placed.")
            .Produces<OrderResponse>(StatusCodes.Status202Accepted)
            .ProducesValidationProblem()
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapGet("/queues", GetQueuesAsync)
            .WithName("GetRabbitMqQueues")
            .WithSummary("Ready messages and consumer count for every queue")
            .Produces<IReadOnlyList<QueueDepth>>();

        group.MapPost("/queues/{queue}/peek", PeekAsync)
            .WithName("PeekRabbitMqQueue")
            .WithSummary("Destructively reads up to limit messages from a queue")
            .WithDescription(
                "Destructive on purpose: RabbitMQ has no log to replay, so inspecting a queue means consuming. " +
                "With the background consumers running this normally returns nothing, because the broker pushes messages to them.")
            .Produces<IReadOnlyList<PeekedMessage>>()
            .ProducesProblem(StatusCodes.Status404NotFound);

        return app;
    }

    private static async Task<Results<Accepted<OrderResponse>, ValidationProblem>> PublishAsync(
        PlaceOrderRequest request,
        string? routingKey,
        IRabbitMqPublisher publisher,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        var errors = OrderValidation.Validate(request);
        if (errors.Count > 0)
        {
            return TypedResults.ValidationProblem(errors);
        }

        var key = string.IsNullOrWhiteSpace(routingKey) ? RabbitMqTopology.OrderPlacedRoutingKey : routingKey.Trim();
        if (!RabbitMqTopology.RoutableKeys.Contains(key, StringComparer.Ordinal))
        {
            // A key no queue is bound to is a legal publish that the broker discards silently, so a
            // typo would look like success. Reject it instead of reporting a message nobody got.
            return TypedResults.ValidationProblem(new Dictionary<string, string[]>
            {
                ["routingKey"] = [$"routingKey must be one of: {string.Join(", ", RabbitMqTopology.RoutableKeys)}."],
            });
        }

        var order = OrderPlaced.Create(request, timeProvider.GetUtcNow());

        var result = await publisher.PublishAsync(order, key, cancellationToken).ConfigureAwait(false);

        return TypedResults.Accepted($"/api/rabbitmq/queues", new OrderResponse(order, [result]));
    }

    private static async Task<Ok<IReadOnlyList<QueueDepth>>> GetQueuesAsync(
        RabbitMqInspector inspector,
        CancellationToken cancellationToken)
    {
        var depths = await inspector.GetQueueDepthsAsync(cancellationToken).ConfigureAwait(false);
        return TypedResults.Ok(depths);
    }

    private static async Task<Results<Ok<IReadOnlyList<PeekedMessage>>, ProblemHttpResult>> PeekAsync(
        string queue,
        int? limit,
        RabbitMqInspector inspector,
        CancellationToken cancellationToken)
    {
        if (!RabbitMqTopology.AllQueues.Contains(queue, StringComparer.Ordinal))
        {
            return TypedResults.Problem(
                statusCode: StatusCodes.Status404NotFound,
                title: "Unknown queue",
                detail: $"Known queues: {string.Join(", ", RabbitMqTopology.AllQueues)}.");
        }

        var take = Math.Clamp(limit ?? 10, 1, 100);
        var messages = await inspector.PeekAsync(queue, take, cancellationToken).ConfigureAwait(false);
        return TypedResults.Ok(messages);
    }
}
