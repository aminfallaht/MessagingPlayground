using MessagingPlayground.Api.Infrastructure;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace MessagingPlayground.Api.RabbitMq;

/// <summary>
/// Owns the single AMQP connection for the whole process and declares the topology once it is
/// open. The official client guide is explicit that connections are long lived and expensive while
/// channels are the cheap unit of multiplexing, so publishers, consumers and the inspector all
/// share this connection and open their own channel.
/// </summary>
public sealed class RabbitMqConnection(IOptions<RabbitMqOptions> options, ILogger<RabbitMqConnection> logger)
    : IAsyncDisposable
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private IConnection? _connection;

    /// <summary>Returns the open connection, opening and declaring the topology on first use.</summary>
    /// <exception cref="BrokerUnavailableException">The broker could not be reached.</exception>
    public async Task<IConnection> GetAsync(CancellationToken cancellationToken)
    {
        if (_connection is { IsOpen: true })
        {
            return _connection;
        }

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_connection is { IsOpen: true })
            {
                return _connection;
            }

            if (_connection is not null)
            {
                await _connection.DisposeAsync().ConfigureAwait(false);
                _connection = null;
            }

            var settings = options.Value;
            var factory = new ConnectionFactory
            {
                HostName = settings.HostName,
                Port = settings.Port,
                UserName = settings.UserName,
                Password = settings.Password,
                VirtualHost = settings.VirtualHost,
                ClientProvidedName = "messaging-playground/api",
                AutomaticRecoveryEnabled = true,
                // Fail fast instead of hanging a request for the default 30 seconds.
                RequestedConnectionTimeout = TimeSpan.FromSeconds(5),
            };

            try
            {
                var connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);

                try
                {
                    await DeclareTopologyAsync(connection, settings.ExchangeName, cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    // A connection without the topology would make every later declare and consumer
                    // fail on a 404 channel error, so drop it and let the next call start over.
                    await connection.DisposeAsync().ConfigureAwait(false);
                    throw;
                }

                // Only publish the connection once its topology exists.
                _connection = connection;
                logger.LogInformation(
                    "Connected to RabbitMQ at {Host}:{Port} vhost {VirtualHost}",
                    settings.HostName,
                    settings.Port,
                    settings.VirtualHost);
                return connection;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new BrokerUnavailableException(
                    "RabbitMQ",
                    $"could not connect to {settings.HostName}:{settings.Port}. Is the broker running? Try: docker compose up -d",
                    ex);
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>Declares the exchanges, queues and bindings the sample relies on. Idempotent.</summary>
    private static async Task DeclareTopologyAsync(IConnection connection, string exchangeName, CancellationToken cancellationToken)
    {
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);

        await channel.ExchangeDeclareAsync(
            exchange: exchangeName,
            type: ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        await channel.ExchangeDeclareAsync(
            exchange: RabbitMqTopology.DeadLetterExchange,
            type: ExchangeType.Direct,
            durable: true,
            autoDelete: false,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        // Quorum queues are replicated and durable; the dead letter exchange is what makes a
        // rejected message inspectable instead of losing it. The dead letter *routing key* has to be
        // set explicitly: without it the broker republishes the message with its original routing
        // key (order.placed, order.cancelled), the direct dead letter exchange has no binding for
        // those, and the nacked message is dropped instead of landing in orders.dead-letter.
        var queueArguments = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["x-queue-type"] = "quorum",
            ["x-dead-letter-exchange"] = RabbitMqTopology.DeadLetterExchange,
            ["x-dead-letter-routing-key"] = RabbitMqTopology.DeadLetterRoutingKey,
        };

        foreach (var (queue, routingKey) in RabbitMqTopology.QueueRoutingKeys)
        {
            await channel.QueueDeclareAsync(
                queue: queue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: queueArguments,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            await channel.QueueBindAsync(
                queue: queue,
                exchange: exchangeName,
                routingKey: routingKey,
                arguments: null,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        await channel.QueueDeclareAsync(
            queue: RabbitMqTopology.DeadLetterQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: new Dictionary<string, object?>(StringComparer.Ordinal) { ["x-queue-type"] = "quorum" },
            cancellationToken: cancellationToken).ConfigureAwait(false);

        await channel.QueueBindAsync(
            queue: RabbitMqTopology.DeadLetterQueue,
            exchange: RabbitMqTopology.DeadLetterExchange,
            routingKey: RabbitMqTopology.DeadLetterRoutingKey,
            arguments: null,
            cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_connection is not null)
        {
            await _connection.DisposeAsync().ConfigureAwait(false);
        }

        _gate.Dispose();
    }
}
