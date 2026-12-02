namespace MessagingPlayground.Api.Infrastructure;

/// <summary>
/// Raised when a broker cannot be reached or rejects a message. Mapped to <c>503 Service Unavailable</c>
/// by <see cref="BrokerUnavailableExceptionHandler"/> so callers get a ProblemDetails body instead of a
/// stack trace, and so the API stays usable when only one broker is down.
/// </summary>
public sealed class BrokerUnavailableException(string broker, string message, Exception? innerException = null)
    : Exception($"{broker} is unavailable: {message}", innerException)
{
    /// <summary>Name of the broker that failed, for logs and the response body.</summary>
    public string Broker { get; } = broker;
}
