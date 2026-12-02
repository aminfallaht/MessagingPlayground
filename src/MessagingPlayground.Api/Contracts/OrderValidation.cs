namespace MessagingPlayground.Api.Contracts;

/// <summary>
/// Validation is deliberately explicit instead of relying on model binding magic: minimal APIs do
/// not validate bodies out of the box, and a sample should teach the boundary, not hide it.
/// The returned keys are camelCase so they line up with the JSON the caller sent.
/// </summary>
internal static class OrderValidation
{
    public static Dictionary<string, string[]> Validate(PlaceOrderRequest? request)
    {
        var errors = new Dictionary<string, string[]>(StringComparer.Ordinal);

        if (request is null)
        {
            errors["request"] = ["A request body is required."];
            return errors;
        }

        if (string.IsNullOrWhiteSpace(request.CustomerId))
        {
            errors["customerId"] = ["customerId is required."];
        }

        if (request.Amount <= 0m)
        {
            errors["amount"] = ["amount must be greater than zero."];
        }

        var currency = request.Currency?.Trim() ?? string.Empty;
        if (currency.Length != 3 || !currency.All(char.IsAsciiLetter))
        {
            errors["currency"] = ["currency must be a three letter ISO-4217 code such as EUR."];
        }

        return errors;
    }
}
