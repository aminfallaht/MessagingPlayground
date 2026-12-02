namespace MessagingPlayground.Api.Contracts;

/// <summary>Outcome of a single publish, reported per broker so the two can be compared.</summary>
/// <param name="Broker">Broker that was asked to take the message.</param>
/// <param name="Published">Whether the broker acknowledged the publish.</param>
/// <param name="Detail">Where the message ended up, or why it did not.</param>
public sealed record PublishResult(string Broker, bool Published, string Detail);

/// <summary>Result of publishing one event to every configured broker.</summary>
public sealed record OrderResponse(OrderPlaced Order, IReadOnlyList<PublishResult> Published);

/// <summary>A queue and how much work is waiting in it.</summary>
public sealed record QueueDepth(string Queue, string RoutingKey, uint ReadyMessages, uint Consumers);

/// <summary>A message read destructively out of a RabbitMQ queue.</summary>
public sealed record PeekedMessage(string Queue, OrderPlaced Order)
{
    /// <summary>Redelivery flag, always false on a first read.</summary>
    public bool Redelivered { get; init; }
}

/// <summary>One Kafka partition with its low and high watermarks.</summary>
public sealed record PartitionInfo(int Partition, long LowWatermark, long HighWatermark)
{
    /// <summary>Number of records currently retained in the partition.</summary>
    public long MessageCount => HighWatermark - LowWatermark;

    /// <summary>Offset of the next record a new consumer would read.</summary>
    public long NextOffset => HighWatermark;
}

/// <summary>State of the topic the sample produces to.</summary>
public sealed record TopicDescription(string Topic, int PartitionCount, IReadOnlyList<PartitionInfo> Partitions);

/// <summary>The consumer group members and which partitions each member owns.</summary>
/// <param name="GroupId">Consumer group id.</param>
/// <param name="State">Group state such as <c>Stable</c> or <c>PreparingRebalance</c>. While a
/// rebalance runs, assignments are empty and lag reads high; that is Kafka re-shuffling partitions.</param>
/// <param name="Members">The members currently in the group.</param>
/// <param name="TotalLag">Sum of the per-partition lag of the assigned partitions.</param>
public sealed record ConsumerGroupDescription(
    string GroupId,
    string State,
    IReadOnlyList<ConsumerGroupMember> Members,
    long TotalLag);

/// <summary>A single consumer instance inside a group.</summary>
public sealed record ConsumerGroupMember(
    string ClientId,
    string ClientHost,
    IReadOnlyList<TopicPartitionAssignment> Assignments);

/// <summary>One partition owned by a group member, with the committed offset and lag.</summary>
public sealed record TopicPartitionAssignment(string Topic, int Partition, long? CommittedOffset, long? Lag);

/// <summary>A record read back from the beginning of the Kafka topic.</summary>
public sealed record ReplayedMessage(string Topic, int Partition, long Offset, OrderPlaced Order);
