using System.Text.Json;
using MessagingPlayground.Api.Contracts;
using MessagingPlayground.Api.Infrastructure;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace MessagingPlayground.Api.RabbitMq;

/// <summary>Publishes order events to the RabbitMQ topic exchange.</summary>
public interface IRabbitMqPublisher
{
    /// <summary>Publishes one event with the given routing key.</summary>
    Task<PublishResult> PublishAsync(OrderPlaced order, string routingKey, CancellationToken cancellationToken);
}

/// <summary>
/// RabbitMQ publisher. Two things are worth noticing for the comparison:
/// the producer only names an exchange and a routing key (it never knows which queues exist), and
/// a channel is opened per publish so the request does not share protocol state with the consumers.
/// </summary>
public sealed class RabbitMqPublisher(
    RabbitMqConnection connection,
    IOptions<RabbitMqOptions> options,
    ILogger<RabbitMqPublisher> logger) : IRabbitMqPublisher
{
    /// <inheritdoc />
    public async Task<PublishResult> PublishAsync(OrderPlaced order, string routingKey, CancellationToken cancellationToken)
    {
        var settings = options.Value;

        try
        {
            var amqpConnection = await connection.GetAsync(cancellationToken).ConfigureAwait(false);
            await using var channel = await amqpConnection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);

            var body = JsonSerializer.SerializeToUtf8Bytes(order, MessagingJsonContext.Default.OrderPlaced);
            var properties = new BasicProperties
            {
                ContentType = "application/json",
                ContentEncoding = "utf-8",
                DeliveryMode = DeliveryModes.Persistent,
                MessageId = order.OrderId.ToString(),
                Type = nameof(OrderPlaced),
                AppId = "messaging-playground",
                Timestamp = new AmqpTimestamp(order.OccurredAt.ToUnixTimeSeconds()),
            };

            await channel.BasicPublishAsync(
                exchange: settings.ExchangeName,
                routingKey: routingKey,
                mandatory: false,
                basicProperties: properties,
                body: body,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            logger.LogInformation(
                "Published {MessageType} {OrderId} to exchange {Exchange} with routing key {RoutingKey}",
                nameof(OrderPlaced),
                order.OrderId,
                settings.ExchangeName,
                routingKey);

            return new PublishResult(
                "RabbitMQ",
                Published: true,
                Detail: $"Exchange '{settings.ExchangeName}', routing key '{routingKey}'. The broker routed copies to every matching queue.");
        }
        catch (BrokerUnavailableException)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw new BrokerUnavailableException("RabbitMQ", "the publish failed, see the inner exception for the broker's answer", ex);
        }
    }
}
