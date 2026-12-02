using System.ComponentModel.DataAnnotations;

namespace MessagingPlayground.Api.Kafka;

/// <summary>Kafka topic and consumer settings, bound and validated from configuration.</summary>
public sealed class KafkaOptions
{
    /// <summary>Configuration section name.</summary>
    public const string SectionName = "Kafka";

    /// <summary>Comma separated broker list, for example <c>localhost:9092</c>.</summary>
    [Required(AllowEmptyStrings = false)]
    public string BootstrapServers { get; init; } = "localhost:9092";

    /// <summary>Topic order events are appended to.</summary>
    [Required(AllowEmptyStrings = false)]
    public string TopicName { get; init; } = "orders.placed";

    /// <summary>
    /// Partitions decide the maximum parallelism of a consumer group and are the unit of ordering.
    /// They cannot be reduced later, only increased.
    /// </summary>
    [Range(1, 100)]
    public int Partitions { get; init; } = 3;

    /// <summary>Replication factor. Keep it 1 for the single node in docker-compose.</summary>
    [Range(1, 10)]
    public short ReplicationFactor { get; init; } = 1;

    /// <summary>Consumer group: the unit that shares partitions between instances.</summary>
    [Required(AllowEmptyStrings = false)]
    public string ConsumerGroup { get; init; } = "orders-processor";

    /// <summary>How many consumer instances the API starts in one process, to show partition sharing.</summary>
    [Range(1, 8)]
    public int ConsumerInstances { get; init; } = 2;

    /// <summary>How long a consumer waits before recreating its client after a failure.</summary>
    public TimeSpan ReconnectDelay { get; init; } = TimeSpan.FromSeconds(5);
}
