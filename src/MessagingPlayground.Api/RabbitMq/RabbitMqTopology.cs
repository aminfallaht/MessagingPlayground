namespace MessagingPlayground.Api.RabbitMq;

/// <summary>
/// The RabbitMQ topology, declared in one place on first connect.
/// <para>
/// This is where RabbitMQ's "smart broker, dumb consumer" model shows up: a topic exchange routes
/// copies of one published message into several queues using wildcard routing keys. The producer
/// knows one exchange and one routing key; the broker does the fan-out. In Kafka the producer has
/// to know the topic and the consumer group does that job instead.
/// </para>
/// </summary>
internal static class RabbitMqTopology
{
    /// <summary>Routing key for an accepted order; matches both <c>order.*</c> and <c>order.placed</c>.</summary>
    public const string OrderPlacedRoutingKey = "order.placed";

    /// <summary>Routing key for a cancelled order; matches only <c>order.*</c>.</summary>
    public const string OrderCancelledRoutingKey = "order.cancelled";

    /// <summary>Queue that receives every order event.</summary>
    public const string BillingQueue = "orders.billing";

    /// <summary>Queue that receives only <c>order.placed</c> events.</summary>
    public const string ShippingQueue = "orders.shipping";

    /// <summary>Queue that receives messages a consumer rejected or that expired.</summary>
    public const string DeadLetterQueue = "orders.dead-letter";

    /// <summary>Exchange dead-lettered messages are republished to.</summary>
    public const string DeadLetterExchange = "orders.dead-letter-exchange";

    /// <summary>Routing key used between the dead letter exchange and its queue.</summary>
    public const string DeadLetterRoutingKey = "dead";

    /// <summary>Queue to routing key bindings for the main exchange.</summary>
    public static IReadOnlyDictionary<string, string> QueueRoutingKeys { get; } = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        [BillingQueue] = "order.*",
        [ShippingQueue] = OrderPlacedRoutingKey,
    };

    /// <summary>Routing keys the sample publishes with; any other key matches no binding.</summary>
    public static IReadOnlyList<string> RoutableKeys { get; } = [OrderPlacedRoutingKey, OrderCancelledRoutingKey];

    /// <summary>Every queue this sample creates, including the dead letter queue.</summary>
    public static IReadOnlyList<string> AllQueues { get; } = [BillingQueue, ShippingQueue, DeadLetterQueue];
}
