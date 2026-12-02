namespace MessagingPlayground.Api.Contracts;

/// <summary>
/// The one domain event both brokers carry. Keeping a single contract in front of two very
/// different transports is the whole point of the sample: the payload stays the same, the
/// delivery semantics (routing, ordering, replay, acknowledgement) are what differ.
/// </summary>
/// <param name="OrderId">Unique id of the order.</param>
/// <param name="CustomerId">Customer that placed the order. Used as the Kafka message key so all
/// events of one customer land on the same partition and stay ordered.</param>
/// <param name="Amount">Order total.</param>
/// <param name="Currency">ISO-4217 currency code.</param>
/// <param name="OccurredAt">When the order was accepted.</param>
public sealed record OrderPlaced(
    Guid OrderId,
    string CustomerId,
    decimal Amount,
    string Currency,
    DateTimeOffset OccurredAt)
{
    /// <summary>Builds the event from an accepted request.</summary>
    public static OrderPlaced Create(PlaceOrderRequest request, DateTimeOffset occurredAt) => new(
        OrderId: Guid.CreateVersion7(),
        CustomerId: request.CustomerId.Trim(),
        Amount: request.Amount,
        Currency: request.Currency.Trim().ToUpperInvariant(),
        OccurredAt: occurredAt);
}
