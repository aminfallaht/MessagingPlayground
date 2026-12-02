namespace MessagingPlayground.Api.Contracts;

/// <summary>Payload accepted by the order endpoints.</summary>
/// <param name="CustomerId">Non-empty customer identifier.</param>
/// <param name="Amount">Order total, must be greater than zero.</param>
/// <param name="Currency">Three letter ISO-4217 code, defaults to EUR.</param>
public sealed record PlaceOrderRequest(string CustomerId, decimal Amount, string Currency = "EUR");
