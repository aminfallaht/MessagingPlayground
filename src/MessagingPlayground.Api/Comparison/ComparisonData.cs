namespace MessagingPlayground.Api.Comparison;

/// <summary>One aspect of the two brokers, side by side.</summary>
public sealed record ComparisonRow(string Aspect, string RabbitMq, string Kafka);

/// <summary>The comparison as an API response.</summary>
public sealed record ComparisonResponse(
    string Summary,
    IReadOnlyList<ComparisonRow> Rows,
    IReadOnlyList<string> PickRabbitMqWhen,
    IReadOnlyList<string> PickKafkaWhen);

/// <summary>
/// The comparison the sample demonstrates. It is deliberately a short, opinionated list rather than
/// a feature matrix: each row is something the running API can actually show you.
/// </summary>
public static class ComparisonData
{
    /// <summary>Builds the comparison document.</summary>
    public static ComparisonResponse Build() => new(
        Summary: "RabbitMQ is a message broker: it routes messages to queues and forgets them once they are acknowledged. " +
                 "Kafka is a distributed log: it appends records that stay readable for as long as retention allows, and consumers track their own position.",
        Rows:
        [
            new("Programming model",
                "Smart broker, dumb consumer. The broker routes, filters and fans out.",
                "Dumb broker, smart consumer. Consumers pull, track offsets and rebalance themselves."),
            new("Unit of storage and ordering",
                "Queue. Ordering is per queue and only as good as the number of competing consumers allows.",
                "Partition inside a topic. Ordering is guaranteed per partition, which is why the key matters."),
            new("Delivery and acknowledgement",
                "The broker pushes. basic.ack confirms, basic.nack with requeue decides retry or dead-letter.",
                "The consumer pulls. The committed offset is the acknowledgement; there is no redelivery."),
            new("Replay",
                "Not possible. A consumed and acknowledged message is gone; message-store plugins aside.",
                "Trivial. Reset the offset or start a new group at the beginning - the records are still there."),
            new("Message lifetime",
                "Until a consumer acknowledges it, or it expires / dead-letters.",
                "Until the retention window (time or size) ends, whether or not anyone consumed it."),
            new("Fan-out to many services",
                "One queue per service, all bound to the same exchange.",
                "One consumer group per service on the same topic."),
            new("Routing and filtering",
                "First class: direct, topic, fanout and headers exchanges, routing keys, per-queue dead-lettering.",
                "Not in the broker. The topic is the address; consumers filter and skip records."),
            new("Retry and poison messages",
                "Nack without requeue into a dead-letter exchange, or a retry-queue topology with delays.",
                "Rewind the offset, produce into a retry topic, or commit and skip - the choice is the consumer's."),
            new("Scaling consumers",
                "Add consumers on the same queue; the broker round-robins deliveries.",
                "Add members to the consumer group; partitions are reassigned, never shared, so partitions cap parallelism."),
            new("Throughput profile",
                "Tens of thousands of messages per second per node, with per-message routing and priority options.",
                "Hundreds of thousands per second and up, because writes are sequential appends to a log."),
            new("Operational weight",
                "Light. One Erlang node is enough for a lot of work; definitions and queues live in the broker.",
                "Heavier. Cluster, partitions, replication factor, retention and group offsets all need decisions."),
        ],
        PickRabbitMqWhen:
        [
            "Work is a task to be done once: send an email, resize an image, charge a card.",
            "You need per-message routing, priorities, delays or complex fan-out.",
            "You want the broker to own retries and dead-letter handling.",
            "Low latency per message matters more than raw throughput.",
        ],
        PickKafkaWhen:
        [
            "Events are facts to be re-read: audit trails, event sourcing, analytics, change data capture.",
            "Several independent services need the same stream and each with its own pace.",
            "You need replay, ordering per entity, or very high throughput.",
            "Records must outlive their consumption for a defined retention period.",
        ]);
}
