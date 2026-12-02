using System.ComponentModel.DataAnnotations;

namespace MessagingPlayground.Api.RabbitMq;

/// <summary>RabbitMQ connection and topology settings, bound and validated from configuration.</summary>
public sealed class RabbitMqOptions
{
    /// <summary>Configuration section name.</summary>
    public const string SectionName = "RabbitMq";

    /// <summary>Broker host name.</summary>
    [Required(AllowEmptyStrings = false)]
    public string HostName { get; init; } = "localhost";

    /// <summary>AMQP port.</summary>
    [Range(1, 65535)]
    public int Port { get; init; } = 5672;

    /// <summary>User name. The default <c>guest</c> account only works from localhost.</summary>
    [Required(AllowEmptyStrings = false)]
    public string UserName { get; init; } = "guest";

    /// <summary>Password.</summary>
    [Required(AllowEmptyStrings = false)]
    public string Password { get; init; } = "guest";

    /// <summary>Virtual host.</summary>
    [Required(AllowEmptyStrings = false)]
    public string VirtualHost { get; init; } = "/";

    /// <summary>Topic exchange every order event is published to.</summary>
    [Required(AllowEmptyStrings = false)]
    public string ExchangeName { get; init; } = "orders";

    /// <summary>
    /// Messages a consumer will accept before acknowledging. RabbitMQ pushes messages to consumers,
    /// so this is the only back-pressure knob; it is the counterpart of Kafka's pull-based polling.
    /// </summary>
    [Range(1, 1000)]
    public ushort PrefetchCount { get; init; } = 10;

    /// <summary>How long a consumer waits before reconnecting after a failure.</summary>
    public TimeSpan ReconnectDelay { get; init; } = TimeSpan.FromSeconds(5);
}
