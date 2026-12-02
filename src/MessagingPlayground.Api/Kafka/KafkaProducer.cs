using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using MessagingPlayground.Api.Contracts;
using MessagingPlayground.Api.Infrastructure;
using Microsoft.Extensions.Options;

namespace MessagingPlayground.Api.Kafka;

/// <summary>
/// Kafka producer. Unlike the RabbitMQ publisher it has to choose a partition (here through the
/// message key), and every message is appended to a durable log rather than removed on
/// acknowledgement. Acks=All plus idempotence makes a retry safe.
/// </summary>
public sealed class KafkaProducer : IDisposable
{
    private readonly KafkaOptions _options;
    private readonly ILogger<KafkaProducer> _logger;
    private readonly IProducer<string, string> _producer;

    /// <summary>Creates the producer once and keeps it alive for the lifetime of the process.</summary>
    public KafkaProducer(IOptions<KafkaOptions> options, ILogger<KafkaProducer> logger)
    {
        _options = options.Value;
        _logger = logger;

        _producer = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            ClientId = "messaging-playground/api",
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 5000,
            SocketTimeoutMs = 5000,
        })
        .SetErrorHandler((_, error) => _logger.LogWarning("Kafka producer error {Code}: {Reason}", error.Code, error.Reason))
        .Build();
    }

    /// <summary>Appends one event to the topic, keyed by customer so per-customer order is preserved.</summary>
    /// <exception cref="BrokerUnavailableException">The record could not be produced.</exception>
    public async Task<PublishResult> PublishAsync(OrderPlaced order, CancellationToken cancellationToken)
    {
        var headers = new Headers
        {
            { "message-type", Encoding.UTF8.GetBytes(nameof(OrderPlaced)) },
            { "content-type", Encoding.UTF8.GetBytes("application/json") },
        };

        var message = new Message<string, string>
        {
            Key = order.CustomerId,
            Value = JsonSerializer.Serialize(order, MessagingJsonContext.Default.OrderPlaced),
            Headers = headers,
            Timestamp = new Timestamp(order.OccurredAt),
        };

        try
        {
            var delivery = await _producer.ProduceAsync(_options.TopicName, message, cancellationToken).ConfigureAwait(false);

            _logger.LogInformation(
                "Produced {MessageType} {OrderId} to {Topic} partition {Partition} offset {Offset}",
                nameof(OrderPlaced),
                order.OrderId,
                delivery.Topic,
                delivery.Partition.Value,
                delivery.Offset.Value);

            return new PublishResult(
                "Kafka",
                Published: true,
                Detail: $"Topic '{delivery.Topic}', partition {delivery.Partition.Value}, offset {delivery.Offset.Value} (key '{order.CustomerId}'). The record stays in the log.");
        }
        catch (ProduceException<string, string> ex)
        {
            throw new BrokerUnavailableException("Kafka", $"{ex.Error.Code}: {ex.Error.Reason}", ex);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw new BrokerUnavailableException(
                "Kafka",
                $"could not produce to {_options.BootstrapServers}. Is the broker running? Try: docker compose up -d",
                ex);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        // Flush gives in-flight records a chance to reach the broker during graceful shutdown.
        _producer.Flush(TimeSpan.FromSeconds(2));
        _producer.Dispose();
    }
}
