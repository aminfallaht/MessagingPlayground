using System.Text.Json;
using System.Text.Json.Serialization;

namespace MessagingPlayground.Api.Contracts;

/// <summary>
/// Source-generated serialization: no reflection at runtime, trimming friendly, and one shared
/// contract for both brokers so a message produced to RabbitMQ and one produced to Kafka are
/// byte-for-byte comparable.
/// </summary>
[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.Never)]
[JsonSerializable(typeof(OrderPlaced))]
public sealed partial class MessagingJsonContext : JsonSerializerContext
{
}
