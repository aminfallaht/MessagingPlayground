using System.Text.Json;
using Confluent.Kafka;
using MessagingPlayground.Api.Contracts;
using Microsoft.Extensions.Options;

namespace MessagingPlayground.Api.Kafka;

/// <summary>
/// One consumer instance of the group. Several of these run in the same process on purpose: they
/// join the group, Kafka rebalances and hands each instance a disjoint set of partitions, and the
/// API can show that split through <c>/api/kafka/consumers</c>. Ordering is only guaranteed
/// per partition, which is why the producer keys messages by customer.
/// </summary>
public sealed class KafkaConsumerService(
    ILogger<KafkaConsumerService> logger,
    IOptions<KafkaOptions> options,
    string instanceName) : BackgroundService
{
    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var settings = options.Value;

        await Task.Yield();

        var config = new ConsumerConfig
        {
            BootstrapServers = settings.BootstrapServers,
            GroupId = settings.ConsumerGroup,
            ClientId = $"messaging-playground/{instanceName}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnablePartitionEof = false,
        };

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var consumer = new ConsumerBuilder<string, string>(config)
                    .SetErrorHandler((_, error) => logger.LogWarning("{Instance} Kafka error {Code}: {Reason}", instanceName, error.Code, error.Reason))
                    .SetPartitionsAssignedHandler((_, partitions) =>
                        logger.LogInformation("{Instance} was assigned {Partitions}", instanceName, string.Join(", ", partitions)))
                    .SetPartitionsRevokedHandler((_, partitions) =>
                        logger.LogInformation("{Instance} lost {Partitions}", instanceName, string.Join(", ", partitions)))
                    .Build();

                consumer.Subscribe(settings.TopicName);
                logger.LogInformation("{Instance} subscribed to {Topic} in group {Group}", instanceName, settings.TopicName, settings.ConsumerGroup);

                while (!stoppingToken.IsCancellationRequested)
                {
                    ConsumeResult<string, string>? result;
                    try
                    {
                        // Kafka is pull based: the consumer asks for the next record and commits the
                        // offset itself. There is no broker-side acknowledgement or redelivery.
                        result = consumer.Consume(stoppingToken);
                    }
                    catch (ConsumeException ex)
                    {
                        logger.LogError(ex, "{Instance} could not consume a record", instanceName);
                        continue;
                    }

                    if (result?.Message is null)
                    {
                        continue;
                    }

                    Handle(result);

                    try
                    {
                        consumer.Commit(result);
                    }
                    catch (KafkaException ex)
                    {
                        logger.LogWarning(ex, "{Instance} could not commit offset {Offset}", instanceName, result.Offset.Value);
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "{Instance} lost its Kafka session; recreating the consumer in {Delay}", instanceName, settings.ReconnectDelay);

                try
                {
                    await Task.Delay(settings.ReconnectDelay, stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }

        logger.LogInformation("{Instance} stopped", instanceName);
    }

    private void Handle(ConsumeResult<string, string> result)
    {
        OrderPlaced? order;
        try
        {
            order = JsonSerializer.Deserialize(result.Message.Value, MessagingJsonContext.Default.OrderPlaced);
        }
        catch (JsonException ex)
        {
            // Kafka has no dead letter queue: the offset is committed anyway, or the consumer would
            // be stuck on the poison record forever. Skipping is the explicit choice here.
            logger.LogError(ex, "{Instance} skipped an undeserialisable record at {Topic}/{Partition}/{Offset}",
                instanceName, result.Topic, result.Partition.Value, result.Offset.Value);
            return;
        }

        if (order is null)
        {
            return;
        }

        logger.LogInformation(
            "{Instance} read order {OrderId} from {Topic}/{Partition} at offset {Offset} (key {Key})",
            instanceName,
            order.OrderId,
            result.Topic,
            result.Partition.Value,
            result.Offset.Value,
            result.Message.Key);
    }
}
