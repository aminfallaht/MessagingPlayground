using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Options;

namespace MessagingPlayground.Api.Kafka;

/// <summary>
/// Creates the topic with the configured partition count, retrying until the broker answers.
/// This runs at startup but does not block it, because the sample is meant to be runnable in any
/// order: <c>docker compose up -d</c> and <c>dotnet run</c> can swap places.
/// <para>
/// Kafka's own topic auto-creation is disabled in <c>docker-compose.yml</c> so the partition count
/// is always the one configured here. Partitions can only be added later, never removed, and adding
/// them silently changes the key-to-partition mapping, so an existing topic is only reported, not altered.
/// </para>
/// </summary>
public sealed class KafkaTopicInitializer(IOptions<KafkaOptions> options, ILogger<KafkaTopicInitializer> logger)
    : BackgroundService
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(5);

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var settings = options.Value;

        await Task.Yield();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var admin = new AdminClientBuilder(new AdminClientConfig
                {
                    BootstrapServers = settings.BootstrapServers,
                    ClientId = "messaging-playground/topic-initializer",
                    SocketTimeoutMs = 5000,
                }).Build();

                var metadata = admin.GetMetadata(TimeSpan.FromSeconds(5));
                var existing = metadata.Topics.FirstOrDefault(topic => topic.Topic == settings.TopicName);

                if (existing is null || existing.Error.Code == ErrorCode.UnknownTopicOrPart)
                {
                    await admin.CreateTopicsAsync(
                        [
                            new TopicSpecification
                            {
                                Name = settings.TopicName,
                                NumPartitions = settings.Partitions,
                                ReplicationFactor = settings.ReplicationFactor,
                            },
                        ],
                        new CreateTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(5) }).ConfigureAwait(false);

                    logger.LogInformation("Created Kafka topic {Topic} with {Partitions} partitions", settings.TopicName, settings.Partitions);
                    return;
                }

                if (existing.Partitions.Count != settings.Partitions)
                {
                    logger.LogWarning(
                        "Kafka topic {Topic} already exists with {Actual} partitions, but {Expected} are configured. Delete the topic to let the API recreate it.",
                        settings.TopicName,
                        existing.Partitions.Count,
                        settings.Partitions);
                }
                else
                {
                    logger.LogInformation("Kafka topic {Topic} already exists with {Partitions} partitions", settings.TopicName, existing.Partitions.Count);
                }

                return;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(
                    "Waiting for Kafka at {BootstrapServers} before creating topic {Topic}: {Reason}",
                    settings.BootstrapServers,
                    settings.TopicName,
                    ex.Message);

                try
                {
                    await Task.Delay(RetryDelay, stoppingToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }
}
