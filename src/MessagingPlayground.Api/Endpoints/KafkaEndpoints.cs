using MessagingPlayground.Api.Contracts;
using MessagingPlayground.Api.Kafka;
using Microsoft.AspNetCore.Http.HttpResults;

namespace MessagingPlayground.Api.Endpoints;

/// <summary>Endpoints that expose Kafka's log, partitions and consumer groups.</summary>
public static class KafkaEndpoints
{
    /// <summary>Maps the Kafka endpoints.</summary>
    public static IEndpointRouteBuilder MapKafkaEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/kafka").WithTags("Kafka");

        group.MapPost("/orders", PublishAsync)
            .WithName("PublishToKafka")
            .WithSummary("Appends an order event to the Kafka topic")
            .WithDescription(
                "The customer id is used as the message key, so every event for one customer goes to the same " +
                "partition and stays ordered. The response shows the partition and offset of the record.")
            .Produces<OrderResponse>(StatusCodes.Status202Accepted)
            .ProducesValidationProblem()
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapGet("/topic", GetTopicAsync)
            .WithName("GetKafkaTopic")
            .WithSummary("Partitions and their low/high watermarks")
            .WithDescription("The watermarks show the size of the retained log, including records that were already consumed.")
            .Produces<TopicDescription>();

        group.MapGet("/consumers", GetConsumerGroupAsync)
            .WithName("GetKafkaConsumerGroup")
            .WithSummary("Consumer group members, their partitions and lag")
            .WithDescription("Two consumer instances run in the API, so this shows Kafka sharing partitions inside one group.")
            .Produces<ConsumerGroupDescription>();

        group.MapGet("/replay", ReplayAsync)
            .WithName("ReplayKafkaTopic")
            .WithSummary("Reads the topic from the beginning with a throwaway consumer group")
            .WithDescription("No effect on the running group: the records are still in the log, so replay is just a different offset.")
            .Produces<IReadOnlyList<ReplayedMessage>>();

        return app;
    }

    private static async Task<Results<Accepted<OrderResponse>, ValidationProblem>> PublishAsync(
        PlaceOrderRequest request,
        KafkaProducer producer,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        var errors = OrderValidation.Validate(request);
        if (errors.Count > 0)
        {
            return TypedResults.ValidationProblem(errors);
        }

        var order = OrderPlaced.Create(request, timeProvider.GetUtcNow());
        var result = await producer.PublishAsync(order, cancellationToken).ConfigureAwait(false);

        return TypedResults.Accepted("/api/kafka/topic", new OrderResponse(order, [result]));
    }

    private static async Task<Ok<TopicDescription>> GetTopicAsync(
        KafkaInspector inspector,
        CancellationToken cancellationToken)
    {
        var topic = await inspector.DescribeTopicAsync(cancellationToken).ConfigureAwait(false);
        return TypedResults.Ok(topic);
    }

    private static async Task<Ok<ConsumerGroupDescription>> GetConsumerGroupAsync(
        KafkaInspector inspector,
        CancellationToken cancellationToken)
    {
        var description = await inspector.DescribeConsumerGroupAsync(cancellationToken).ConfigureAwait(false);
        return TypedResults.Ok(description);
    }

    private static async Task<Ok<IReadOnlyList<ReplayedMessage>>> ReplayAsync(
        int? limit,
        KafkaInspector inspector,
        CancellationToken cancellationToken)
    {
        var take = Math.Clamp(limit ?? 20, 1, 200);
        var messages = await inspector.ReplayAsync(take, cancellationToken).ConfigureAwait(false);
        return TypedResults.Ok(messages);
    }
}
