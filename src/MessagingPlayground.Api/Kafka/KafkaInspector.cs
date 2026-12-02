using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using MessagingPlayground.Api.Contracts;
using MessagingPlayground.Api.Infrastructure;
using Microsoft.Extensions.Options;
using ConsumerGroupDescription = MessagingPlayground.Api.Contracts.ConsumerGroupDescription;
using TopicDescription = MessagingPlayground.Api.Contracts.TopicDescription;

namespace MessagingPlayground.Api.Kafka;

/// <summary>Reads broker-side Kafka state: partitions, watermarks, group members and offsets.</summary>
public sealed class KafkaInspector(IOptions<KafkaOptions> options)
{
    private readonly KafkaOptions _options = options.Value;

    /// <summary>Partitions and their low/high watermarks, i.e. how much log is retained.</summary>
    public Task<TopicDescription> DescribeTopicAsync(CancellationToken cancellationToken) => Task.Run(() =>
    {
        try
        {
            using var admin = CreateAdminClient();
            var metadata = admin.GetMetadata(_options.TopicName, TimeSpan.FromSeconds(5));
            var topic = metadata.Topics.FirstOrDefault(candidate => candidate.Error.Code == ErrorCode.NoError);

            if (topic is null)
            {
                return new TopicDescription(_options.TopicName, 0, []);
            }

            using var consumer = CreateConsumer();

            var partitions = new List<PartitionInfo>(topic.Partitions.Count);
            foreach (var partition in topic.Partitions)
            {
                var watermarks = consumer.QueryWatermarkOffsets(
                    new TopicPartition(_options.TopicName, partition.PartitionId),
                    TimeSpan.FromSeconds(5));

                partitions.Add(new PartitionInfo(partition.PartitionId, watermarks.Low.Value, watermarks.High.Value));
            }

            return new TopicDescription(_options.TopicName, partitions.Count, partitions);
        }
        catch (KafkaException ex)
        {
            throw Unavailable(ex);
        }
    }, cancellationToken);

    /// <summary>
    /// Members of the consumer group and the partitions each one owns. This is Kafka's counterpart
    /// of RabbitMQ's competing consumers: the group assigns partitions, and lag is measured against
    /// the log offset rather than a queue depth.
    /// </summary>
    public async Task<ConsumerGroupDescription> DescribeConsumerGroupAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await DescribeConsumerGroupCoreAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (KafkaException ex)
        {
            throw Unavailable(ex);
        }
    }

    private async Task<ConsumerGroupDescription> DescribeConsumerGroupCoreAsync(CancellationToken cancellationToken)
    {
        using var admin = CreateAdminClient();
        using var watermarkConsumer = CreateConsumer();

        var described = await admin.DescribeConsumerGroupsAsync(
                [_options.ConsumerGroup],
                new DescribeConsumerGroupsOptions { RequestTimeout = TimeSpan.FromSeconds(5) })
            .WaitAsync(cancellationToken).ConfigureAwait(false);

        var committed = await admin.ListConsumerGroupOffsetsAsync(
                [new ConsumerGroupTopicPartitions(_options.ConsumerGroup, null)],
                new ListConsumerGroupOffsetsOptions { RequestTimeout = TimeSpan.FromSeconds(5) })
            .WaitAsync(cancellationToken).ConfigureAwait(false);

        var committedOffsets = committed
            .SelectMany(result => result.Partitions)
            .Where(offset => offset.TopicPartition.Topic == _options.TopicName)
            .ToDictionary(offset => offset.TopicPartition.Partition, offset => offset.Offset.Value);

        var members = new List<ConsumerGroupMember>();
        var totalLag = 0L;
        var state = ConsumerGroupState.Unknown.ToString();

        foreach (var group in described.ConsumerGroupDescriptions)
        {
            state = group.State.ToString();

            foreach (var member in group.Members)
            {
                var assignments = new List<TopicPartitionAssignment>();

                foreach (var topicPartition in member.Assignment.TopicPartitions)
                {
                    long high;
                    try
                    {
                        high = watermarkConsumer.QueryWatermarkOffsets(topicPartition, TimeSpan.FromSeconds(5)).High.Value;
                    }
                    catch (KafkaException)
                    {
                        high = 0;
                    }

                    var hasCommitted = committedOffsets.TryGetValue(topicPartition.Partition, out var committedOffset)
                                       && committedOffset >= 0;

                    var lag = hasCommitted ? Math.Max(0, high - committedOffset) : high;
                    totalLag += lag;

                    assignments.Add(new TopicPartitionAssignment(
                        topicPartition.Topic,
                        topicPartition.Partition.Value,
                        hasCommitted ? committedOffset : null,
                        lag));
                }

                members.Add(new ConsumerGroupMember(member.ClientId, member.Host, assignments));
            }
        }

        return new ConsumerGroupDescription(_options.ConsumerGroup, state, members, totalLag);
    }

    /// <summary>
    /// Reads the topic from the beginning with a throwaway consumer group, leaving the running group
    /// untouched. This is the capability RabbitMQ does not have: the records are still in the log,
    /// so replay is only a different starting offset.
    /// </summary>
    public Task<IReadOnlyList<ReplayedMessage>> ReplayAsync(int limit, CancellationToken cancellationToken) => Task.Run(() =>
    {
        try
        {
            return Replay(limit, cancellationToken);
        }
        catch (KafkaException ex)
        {
            throw Unavailable(ex);
        }
    }, cancellationToken);

    private IReadOnlyList<ReplayedMessage> Replay(int limit, CancellationToken cancellationToken)
    {
        using var admin = CreateAdminClient();
        var metadata = admin.GetMetadata(_options.TopicName, TimeSpan.FromSeconds(5));
        var topic = metadata.Topics.FirstOrDefault(candidate => candidate.Error.Code == ErrorCode.NoError);

        if (topic is null)
        {
            return (IReadOnlyList<ReplayedMessage>)[];
        }

        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = $"messaging-playground-replay-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            ClientId = "messaging-playground/replay",
        }).Build();

        consumer.Assign(topic.Partitions.Select(partition =>
            new TopicPartitionOffset(new TopicPartition(_options.TopicName, partition.PartitionId), Offset.Beginning)));

        var messages = new List<ReplayedMessage>(limit);
        var emptyPolls = 0;

        while (messages.Count < limit && emptyPolls < 5 && !cancellationToken.IsCancellationRequested)
        {
            var result = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (result?.Message is null)
            {
                emptyPolls++;
                continue;
            }

            emptyPolls = 0;

            OrderPlaced? order = null;
            try
            {
                order = JsonSerializer.Deserialize(result.Message.Value, MessagingJsonContext.Default.OrderPlaced);
            }
            catch (JsonException)
            {
                // Records written by another producer are not part of this demo.
            }

            if (order is not null)
            {
                messages.Add(new ReplayedMessage(result.Topic, result.Partition.Value, result.Offset.Value, order));
            }
        }

        consumer.Close();
        return messages;
    }

    private static BrokerUnavailableException Unavailable(KafkaException exception) =>
        new("Kafka", $"{exception.Error.Code}: {exception.Error.Reason}", exception);

    private IAdminClient CreateAdminClient() => new AdminClientBuilder(new AdminClientConfig
    {
        BootstrapServers = _options.BootstrapServers,
        ClientId = "messaging-playground/inspector",
        SocketTimeoutMs = 5000,
    }).Build();

    private IConsumer<string, string> CreateConsumer() => new ConsumerBuilder<string, string>(new ConsumerConfig
    {
        BootstrapServers = _options.BootstrapServers,
        ClientId = "messaging-playground/inspector-consumer",
        GroupId = $"messaging-playground-inspector-{Guid.NewGuid():N}",
        AutoOffsetReset = AutoOffsetReset.Earliest,
        EnableAutoCommit = false,
    }).Build();
}
