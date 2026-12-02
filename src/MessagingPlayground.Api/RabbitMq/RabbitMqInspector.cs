using System.Text.Json;
using MessagingPlayground.Api.Contracts;

namespace MessagingPlayground.Api.RabbitMq;

/// <summary>Reads broker-side state so the API can show what RabbitMQ actually holds.</summary>
public sealed class RabbitMqInspector(RabbitMqConnection connection)
{
    /// <summary>
    /// Returns the depth of every queue. Counts come from a passive declare, which only asks the
    /// broker for existing state; it creates nothing.
    /// </summary>
    public async Task<IReadOnlyList<QueueDepth>> GetQueueDepthsAsync(CancellationToken cancellationToken)
    {
        var amqpConnection = await connection.GetAsync(cancellationToken).ConfigureAwait(false);
        await using var channel = await amqpConnection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);

        var depths = new List<QueueDepth>(RabbitMqTopology.AllQueues.Count);
        foreach (var queue in RabbitMqTopology.AllQueues)
        {
            var declared = await channel.QueueDeclarePassiveAsync(queue, cancellationToken: cancellationToken).ConfigureAwait(false);
            var routingKey = RabbitMqTopology.QueueRoutingKeys.GetValueOrDefault(queue, RabbitMqTopology.DeadLetterRoutingKey);
            depths.Add(new QueueDepth(queue, routingKey, declared.MessageCount, declared.ConsumerCount));
        }

        return depths;
    }

    /// <summary>
    /// Reads messages with <c>basic.get</c> and acknowledges them, which removes them from the queue.
    /// This is the point of the endpoint: RabbitMQ has no log to replay, so inspecting usually means
    /// consuming. With live consumers attached this normally returns nothing, because the broker
    /// pushes messages straight to them.
    /// </summary>
    public async Task<IReadOnlyList<PeekedMessage>> PeekAsync(string queue, int limit, CancellationToken cancellationToken)
    {
        var amqpConnection = await connection.GetAsync(cancellationToken).ConfigureAwait(false);
        await using var channel = await amqpConnection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);

        var messages = new List<PeekedMessage>(limit);
        for (var i = 0; i < limit; i++)
        {
            var result = await channel.BasicGetAsync(queue, autoAck: false, cancellationToken: cancellationToken).ConfigureAwait(false);
            if (result is null)
            {
                break;
            }

            var order = JsonSerializer.Deserialize(result.Body.Span, MessagingJsonContext.Default.OrderPlaced);

            // Acknowledging before returning means a failed HTTP response still loses the message.
            await channel.BasicAckAsync(result.DeliveryTag, multiple: false, cancellationToken: cancellationToken).ConfigureAwait(false);

            if (order is not null)
            {
                messages.Add(new PeekedMessage(queue, order) { Redelivered = result.Redelivered });
            }
        }

        return messages;
    }
}
