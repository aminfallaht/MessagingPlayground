using System.Text.Json;
using MessagingPlayground.Api.Contracts;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace MessagingPlayground.Api.RabbitMq;

/// <summary>
/// Base class for the sample's RabbitMQ consumers. RabbitMQ pushes deliveries, so the service
/// subscribes once and then waits; the loop below exists only to reconnect when the connection or
/// channel dies (channels are closed by protocol errors, connections by the network).
/// </summary>
public abstract class RabbitMqQueueConsumer(
    ILogger logger,
    RabbitMqConnection connection,
    IOptions<RabbitMqOptions> options) : BackgroundService
{
    /// <summary>Queue this consumer subscribes to.</summary>
    protected abstract string QueueName { get; }

    /// <summary>Handles one deserialised event. Throwing dead-letters the message.</summary>
    protected abstract Task HandleAsync(OrderPlaced order, string routingKey, CancellationToken cancellationToken);

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var settings = options.Value;

        // Free the startup thread: hosted services must not block StartAsync.
        await Task.Yield();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var amqpConnection = await connection.GetAsync(stoppingToken).ConfigureAwait(false);
                await using var channel = await amqpConnection.CreateChannelAsync(cancellationToken: stoppingToken).ConfigureAwait(false);

                // Prefetch is RabbitMQ's back-pressure: the broker will not push more than this many
                // unacknowledged messages to this consumer.
                await channel.BasicQosAsync(
                    prefetchSize: 0,
                    prefetchCount: settings.PrefetchCount,
                    global: false,
                    cancellationToken: stoppingToken).ConfigureAwait(false);

                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.ReceivedAsync += (_, args) => ProcessAsync(channel, args, stoppingToken);

                var consumerTag = await channel.BasicConsumeAsync(
                    queue: QueueName,
                    autoAck: false,
                    consumer: consumer,
                    cancellationToken: stoppingToken).ConfigureAwait(false);

                logger.LogInformation("RabbitMQ consumer {ConsumerTag} listening on queue {Queue}", consumerTag, QueueName);

                await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "RabbitMQ consumer for {Queue} stopped; retrying in {Delay}",
                    QueueName,
                    settings.ReconnectDelay);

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

        logger.LogInformation("RabbitMQ consumer for {Queue} stopped", QueueName);
    }

    private async Task ProcessAsync(IChannel channel, BasicDeliverEventArgs args, CancellationToken cancellationToken)
    {
        try
        {
            var order = JsonSerializer.Deserialize(args.Body.Span, MessagingJsonContext.Default.OrderPlaced)
                        ?? throw new JsonException("The message body was empty.");

            await HandleAsync(order, args.RoutingKey, cancellationToken).ConfigureAwait(false);

            // Manual acknowledgement: the message leaves the queue only after the work succeeded.
            await channel.BasicAckAsync(args.DeliveryTag, multiple: false, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Shutting down: leave the delivery unacknowledged so the broker redelivers it later.
        }
        catch (Exception ex)
        {
            // Unreadable body or failed handler: either way requeueing would only spin, so
            // requeue: false hands the message to the dead letter exchange. Catching everything here
            // matters - an exception escaping this handler would leave the delivery unacknowledged
            // until the channel closes, silently eating the consumer's prefetch budget.
            logger.LogError(
                ex,
                "Queue {Queue} could not process message {MessageId}; dead lettering it",
                QueueName,
                args.BasicProperties.MessageId);

            await channel.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: false, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
    }
}
